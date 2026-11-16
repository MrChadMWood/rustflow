//! Genuine registered records and passive snapshots; no worker testimony.
use super::*;
use std::time::Instant;

#[test]
fn mapping_preview_inherits_complete_operation_proof_and_reconstruction_budgets() {
    let profile = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let parent = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap();
    let path = parent.join(format!("mapping-preview-{}", event_id("command").unwrap()));
    let event = |n: usize| format!("command:r128:{n:032x}");
    initialize(&path, &event(1), &profile).unwrap();
    let (source, target, mapping_id, chain_id, owner) = {
        let mut store = Store::open(&path, &profile).unwrap();
        let owner = store.stamp();
        let mut ids = Vec::new();
        for (n, values) in [vec!["a", "b"], vec!["all"], vec!["region"]]
            .into_iter()
            .enumerate()
        {
            let payload = object!({"axes":["key"],"members":values.into_iter().map(|key|object!({"key":{"tag":"text","value":key}})).collect::<Vec<_>>()});
            let record =
                flow_model::asset::AssetPayload::parse("partition_space", &payload, profile.limits)
                    .unwrap()
                    .record(profile.limits)
                    .unwrap();
            store
                .register_asset_record(&owner, &event(n + 2), &record)
                .unwrap();
            ids.push(record["record_id"].as_str().unwrap().to_owned());
        }
        let mapping=flow_model::asset::AssetPayload::parse("partition_mapping",&object!({"source_space_revision_id":ids[0],"target_space_revision_id":ids[1],"pairs":[[0,0],[1,0]]}),profile.limits).unwrap().record(profile.limits).unwrap();
        store
            .register_asset_record(&owner, &event(5), &mapping)
            .unwrap();
        let second = flow_model::asset::AssetPayload::parse("partition_mapping",
            &object!({"source_space_revision_id":ids[1],"target_space_revision_id":ids[2],"pairs":[[0,0]]}),
            profile.limits).unwrap().record(profile.limits).unwrap();
        store
            .register_asset_record(&owner, &event(6), &second)
            .unwrap();
        (
            ids.remove(0),
            ids.remove(0),
            mapping["record_id"].as_str().unwrap().to_owned(),
            second["record_id"].as_str().unwrap().to_owned(),
            owner,
        )
    };
    {
        let snapshot = Snapshot::open(&path, &profile).unwrap();
        let request = object!({"direction":"FORWARD","source_space_revision_id":source,"target_space_revision_id":target,"pairs":[[0,0],[1,0]],"member_indices":[1]});
        let expected = snapshot.map_partitions(&request).unwrap();
        let before = state(&snapshot.connection).unwrap();
        let records = || {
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
        let original_records = records();
        let registered =
            object!({"mapping_relation_id":mapping_id,"direction":"FORWARD","member_indices":[1]});
        let chain = object!({"mapping_relation_ids":[mapping_id,chain_id],"direction":"FORWARD","member_indices":[1]});
        assert_eq!(
            snapshot.map_partitions(&chain).unwrap()["mapped"]["member_indices"],
            object!([0])
        );
        let inverse = object!({"mapping_relation_ids":[mapping_id,chain_id],"direction":"INVERSE","member_indices":[0]});
        assert_eq!(
            snapshot.map_partitions(&inverse).unwrap()["mapped"]["member_indices"],
            object!([0, 1])
        );
        let one_link = object!({"mapping_relation_ids":[mapping_id],"direction":"FORWARD","member_indices":[1]});
        for field in [
            "selected",
            "mapped",
            "source_space_revision_id",
            "target_space_revision_id",
            "read_cut",
        ] {
            assert_eq!(
                snapshot.map_partitions(&one_link).unwrap()[field],
                snapshot.map_partitions(&registered).unwrap()[field]
            );
        }
        for candidate in [&request, &registered, &one_link, &chain, &inverse] {
            let candidate_expected = snapshot.map_partitions(candidate).unwrap();
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &profile, Instant::now())
                    .unwrap();
            let initial = read_operation::remaining_work(&snapshot.connection);
            assert_eq!(
                snapshot.map_partitions(candidate).unwrap(),
                candidate_expected
            );
            let cost = initial - read_operation::remaining_work(&snapshot.connection);
            operation.finish(&snapshot.connection, Ok(())).unwrap();
            assert!(cost > 1 && cost < initial);
            eprintln!(
                "mapping_preview_complete_work={cost} chain={} inverse={}",
                candidate.get("mapping_relation_ids").is_some(),
                candidate["direction"] == "INVERSE"
            );
            let exact =
                read_operation::Operation::begin(&snapshot.connection, &profile, Instant::now())
                    .unwrap();
            read_operation::step(&snapshot.connection, initial - cost).unwrap();
            assert_eq!(
                snapshot.map_partitions(candidate).unwrap(),
                candidate_expected
            );
            exact.finish(&snapshot.connection, Ok(())).unwrap();
            for allowed in [cost - 1, 0] {
                let operation = read_operation::Operation::begin(
                    &snapshot.connection,
                    &profile,
                    Instant::now(),
                )
                .unwrap();
                read_operation::step(&snapshot.connection, initial - allowed).unwrap();
                assert_eq!(
                    snapshot.map_partitions(candidate),
                    Err(Error("RESOURCE_LIMIT"))
                );
                assert_eq!(
                    operation.finish(&snapshot.connection, Ok(())),
                    Err(Error("RESOURCE_LIMIT"))
                );
                assert_eq!(state(&snapshot.connection).unwrap(), before);
                assert_eq!(records(), original_records);
            }
            assert_eq!(
                snapshot.map_partitions(candidate).unwrap(),
                candidate_expected
            );
        }
        let reversed = object!({"mapping_relation_ids":[chain_id,mapping_id],"direction":"FORWARD","member_indices":[0]});
        assert_eq!(
            snapshot.map_partitions(&reversed),
            Err(Error("PARTITION_SPACE_REVISION_MISMATCH"))
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(records(), original_records);
        // Exhaust the same operation after a genuine first-space proof. The
        // second loader cannot reset it or fetch/return a proportional body.
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &profile, Instant::now())
                .unwrap();
        snapshot.mapping_space(&owner, &source).unwrap();
        read_operation::step(
            &snapshot.connection,
            read_operation::remaining_work(&snapshot.connection),
        )
        .unwrap();
        assert_eq!(
            snapshot.mapping_space(&owner, &target).err(),
            Some(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            operation.finish(&snapshot.connection, Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        );
        // A registered record proof does not exempt the additional typed-copy
        // preflight. This allowance reaches nested payload fields, then refuses.
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &profile, Instant::now())
                .unwrap();
        let record = context_records::read(
            &snapshot.connection,
            &profile,
            &owner,
            snapshot.cut,
            &source,
            context_records::Kind::Asset("partition_space"),
        )
        .unwrap();
        let remaining = read_operation::remaining_work(&snapshot.connection);
        read_operation::step(&snapshot.connection, remaining - 200).unwrap();
        assert_eq!(
            read_operation::copy_value(&snapshot.connection, &profile, &record, 0),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            operation.finish(&snapshot.connection, Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(records(), original_records);
        assert_eq!(snapshot.map_partitions(&request).unwrap(), expected);
    }
    std::fs::remove_dir_all(path).unwrap();
}
