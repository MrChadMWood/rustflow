//! Genuine typed-space history plus surrounding sparse-space invocation proof.
use super::*;
use std::time::Instant;

#[test]
fn closure_success_memo_cannot_replace_predecessor_owner_cut_or_receipt_proofs() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let parent = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap();
    for damage in ["fact", "receipt", "missing_ancestor"] {
        let path = parent.join(format!(
            "membership-closure-{}",
            event_id("command").unwrap()
        ));
        let event = |n| format!("command:r128:{n:032x}");
        initialize(&path, &event(1), &p).unwrap();
        {
            let mut store = Store::open(&path, &p).unwrap();
            let owner = store.stamp();
            let first=flow_model::asset::AssetPayload::parse("partition_membership",&object!({"axis":"tenant","value_type":"TEXT",
                "previous_revision_id":null,"active_values":[{"tag":"text","value":"a"},{"tag":"text","value":"b"}],"retired_values":[]}),p.limits).unwrap().record(p.limits).unwrap();
            let first_receipt = store
                .register_asset_record(&owner, &event(2), &first)
                .unwrap();
            let first_birth = first_receipt["committed_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            let second=flow_model::asset::AssetPayload::parse("partition_membership",&object!({"axis":"tenant","value_type":"TEXT",
                "previous_revision_id":first["record_id"],"active_values":[{"tag":"text","value":"a"}],"retired_values":[{"tag":"text","value":"b"}]}),p.limits).unwrap().record(p.limits).unwrap();
            let receipt = store
                .register_asset_record(&owner, &event(3), &second)
                .unwrap();
            let birth = receipt["committed_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            let typed_space=flow_model::asset::AssetPayload::parse("partition_space",&object!({"axes":["tenant"],
                "axis_definitions":{"tenant":{"kind":"DYNAMIC","membership_revision_id":second["record_id"]}},
                "members":[{"tenant":{"tag":"text","value":"a"}}]}),p.limits).unwrap().record(p.limits).unwrap();
            let space_receipt = store
                .register_asset_record(&owner, &event(5), &typed_space)
                .unwrap();
            let space_birth = space_receipt["committed_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            let space_id = typed_space["record_id"].as_str().unwrap();
            let neighbor = flow_model::asset::AssetPayload::parse(
                "asset_key",
                &object!({"namespace":"membership","path":["neighbor"]}),
                p.limits,
            )
            .unwrap()
            .record(p.limits)
            .unwrap();
            store
                .register_asset_record(&owner, &event(4), &neighbor)
                .unwrap();
            let label_space = flow_model::asset::AssetPayload::parse(
                "partition_space",
                &object!({
                "axes":["label"],"members":[{"label":{"tag":"text","value":"valid"}}]}),
                p.limits,
            )
            .unwrap()
            .record(p.limits)
            .unwrap();
            let label_receipt = store
                .register_asset_record(&owner, &event(6), &label_space)
                .unwrap();
            let cut = state(&store.connection).unwrap()["last_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            assert!(cut > birth);
            let later = flow_model::asset::AssetPayload::parse(
                "asset_key",
                &object!({
                "namespace":"membership","path":["later-birth"]}),
                p.limits,
            )
            .unwrap()
            .record(p.limits)
            .unwrap();
            let later_receipt = store
                .register_asset_record(&owner, &event(7), &later)
                .unwrap();
            let later_birth = later_receipt["committed_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            store
                .register_asset_record(&owner, &event(8), &label_space)
                .unwrap();
            let id = second["record_id"].as_str().unwrap();
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            assets::validate_registered_closure(&store.connection, &p, &owner, birth, id).unwrap();
            pinned_space(&store.connection, &p, &owner, space_birth, space_id).unwrap();
            assert!(
                pinned_space(&store.connection, &p, &owner, space_birth - 1, space_id).is_err()
            );
            assert!(
                assets::validate_registered_closure(&store.connection, &p, &owner, birth - 1, id)
                    .is_err()
            );
            let wrong = OwnerStamp {
                incarnation: "incarnation:r128:ffffffffffffffffffffffffffffffff".into(),
                generation: owner.generation,
            };
            assert!(
                assets::validate_registered_closure(&store.connection, &p, &wrong, cut, id)
                    .is_err()
            );
            assert!(pinned_space(&store.connection, &p, &wrong, cut, space_id).is_err());
            if damage == "fact" {
                store
                    .connection
                    .execute(
                        "UPDATE facts SET body_digest=? WHERE sequence=?",
                        params![format!("sha256:{}", "0".repeat(64)), first_birth],
                    )
                    .unwrap();
            } else if damage == "receipt" {
                store
                    .connection
                    .execute(
                        "UPDATE intents SET receipt_digest=? WHERE committed_sequence=?",
                        params![format!("sha256:{}", "0".repeat(64)), first_birth],
                    )
                    .unwrap();
            } else {
                store
                    .connection
                    .execute(
                        "DELETE FROM records WHERE record_id=?1",
                        [&first["record_id"].as_str().unwrap()],
                    )
                    .unwrap();
            }
            // Root success is warm; a later real context must still traverse
            // and authenticate the predecessor rather than inherit that success.
            assert!(
                assets::validate_registered_closure(&store.connection, &p, &owner, cut, id)
                    .is_err()
            );
            assert!(pinned_space(&store.connection, &p, &owner, cut, space_id).is_err());
            assets::validate_registered_closure(
                &store.connection,
                &p,
                &owner,
                cut,
                neighbor["record_id"].as_str().unwrap(),
            )
            .unwrap();
            operation.finish(&store.connection, Ok(())).unwrap();
            // Exact failure identity: a retained ancestor failure cannot become
            // semantic absence merely because a later declaration is unavailable.
            let tasks = object!({"payload":{"tasks":[{"path":"a_bad"},{"path":"z_missing"}]}});
            let missing = object!({"space_revision_id":format!("partition_space:sha256:{}", "f".repeat(64)),"member_index":0});
            let bad = object!({"arguments":{"task_partitions":{
                "a_bad":{"space_revision_id":space_id,"member_index":0},"z_missing":missing}}});
            let header = state(&store.connection).unwrap();
            assert!(matches!(
                task_assignments(&store.connection, &p, &owner, cut, &bad, &tasks),
                Err(Error("CORRUPT_STORE"))
            ));
            let unavailable = object!({"arguments":{"task_partitions":{"z_missing":missing}}});
            assert!(matches!(
                task_assignments(&store.connection, &p, &owner, cut, &unavailable, &tasks),
                Err(Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"))
            ));
            let valid = object!({"arguments":{"task_partitions":{"a_bad":{
                "space_revision_id":label_space["record_id"],"member_index":0}}}});
            task_assignments(&store.connection, &p, &owner, cut, &valid, &tasks).unwrap();
            let label_birth = label_receipt["committed_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            assert!(matches!(
                task_assignments(
                    &store.connection,
                    &p,
                    &owner,
                    label_birth - 1,
                    &valid,
                    &tasks
                ),
                Err(Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"))
            ));
            store
                .connection
                .execute_batch("SAVEPOINT deleted_declared_root")
                .unwrap();
            store
                .connection
                .execute(
                    "DELETE FROM records WHERE record_id=?1",
                    [label_space["record_id"].as_str().unwrap()],
                )
                .unwrap();
            assert!(matches!(
                task_assignments(&store.connection, &p, &owner, cut, &valid, &tasks),
                Err(Error("CORRUPT_STORE"))
            ));
            store
                .connection
                .execute_batch("ROLLBACK TO deleted_declared_root; RELEASE deleted_declared_root")
                .unwrap();
            task_assignments(&store.connection, &p, &owner, cut, &valid, &tasks).unwrap();
            assert_eq!(state(&store.connection).unwrap(), header);
            store
                .connection
                .execute_batch("SAVEPOINT forged_future_birth")
                .unwrap();
            store
                .connection
                .execute(
                    "UPDATE records SET created_sequence=?2 WHERE record_id=?1",
                    params![label_space["record_id"].as_str().unwrap(), later_birth],
                )
                .unwrap();
            assert!(matches!(
                task_assignments(&store.connection, &p, &owner, cut, &valid, &tasks),
                Err(Error("CORRUPT_STORE"))
            ));
            store
                .connection
                .execute_batch("ROLLBACK TO forged_future_birth; RELEASE forged_future_birth")
                .unwrap();
            task_assignments(&store.connection, &p, &owner, cut, &valid, &tasks).unwrap();
            assert_eq!(state(&store.connection).unwrap(), header);
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            assert!(
                assets::validate_registered_closure(&store.connection, &p, &owner, cut, id)
                    .is_err()
            );
            assets::validate_registered_closure(
                &store.connection,
                &p,
                &owner,
                cut,
                neighbor["record_id"].as_str().unwrap(),
            )
            .unwrap();
            operation.finish(&store.connection, Ok(())).unwrap();
        }
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[test]
fn typed_membership_history_and_sparse_invocation_share_complete_operation_bounds() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let parent = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap();
    let path = parent.join(format!("membership-proof-{}", event_id("command").unwrap()));
    let event = |n| format!("command:r128:{n:032x}");
    initialize(&path, &event(1), &p).unwrap();
    let (space_id, owner) = {
        let mut store = Store::open(&path, &p).unwrap();
        let owner = store.stamp();
        let mut previous = Value::Null;
        for (index, (active, retired)) in [
            (vec!["a", "b"], vec![]),
            (vec!["a", "b", "c"], vec![]),
            (vec!["a", "c"], vec!["b"]),
            (vec!["a", "b", "c"], vec![]),
        ]
        .into_iter()
        .enumerate()
        {
            let payload = object!({"axis":"tenant","value_type":"TEXT","previous_revision_id":previous,
                "active_values":active.into_iter().map(|s|object!({"tag":"text","value":s})).collect::<Vec<_>>(),
                "retired_values":retired.into_iter().map(|s|object!({"tag":"text","value":s})).collect::<Vec<_>>()});
            let record =
                flow_model::asset::AssetPayload::parse("partition_membership", &payload, p.limits)
                    .unwrap()
                    .record(p.limits)
                    .unwrap();
            store
                .register_asset_record(&owner, &event(index + 2), &record)
                .unwrap();
            previous = record["record_id"].clone();
        }
        let record=flow_model::asset::AssetPayload::parse("partition_space",&object!({"axes":["region","tenant"],
            "axis_definitions":{"region":{"kind":"STATIC","value_type":"TEXT","values":[{"tag":"text","value":"north"},{"tag":"text","value":"south"}]},
              "tenant":{"kind":"DYNAMIC","membership_revision_id":previous}},
            "members":[{"region":{"tag":"text","value":"north"},"tenant":{"tag":"text","value":"a"}},
                       {"region":{"tag":"text","value":"south"},"tenant":{"tag":"text","value":"c"}}]}),p.limits).unwrap().record(p.limits).unwrap();
        store
            .register_asset_record(&owner, &event(10), &record)
            .unwrap();
        (record["record_id"].as_str().unwrap().to_owned(), owner)
    };
    {
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let command =
            object!({"arguments":{"partition":{"space_revision_id":space_id,"member_index":1}}});
        let read = || {
            resolve(&snapshot.connection, &p, &owner, snapshot.cut, &command)
                .map(|bound| bound.unwrap().coordinate().clone())
        };
        let expected = read().unwrap();
        assert_eq!(
            expected.values["tenant"],
            object!({"tag":"text","value":"c"})
        );
        let before = state(&snapshot.connection).unwrap();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        let initial = read_operation::remaining_work(&snapshot.connection);
        assert_eq!(read().unwrap(), expected);
        let cost = initial - read_operation::remaining_work(&snapshot.connection);
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        for allowed in [cost, cost - 1, 0] {
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
            read_operation::step(&snapshot.connection, initial - allowed).unwrap();
            let actual = read();
            if allowed == cost {
                assert_eq!(actual, Ok(expected.clone()));
            } else {
                assert_eq!(actual, Err(Error("RESOURCE_LIMIT")));
            }
            assert_eq!(
                operation.finish(&snapshot.connection, Ok(())).is_ok(),
                allowed == cost
            );
            assert_eq!(state(&snapshot.connection).unwrap(), before);
        }
        assert_eq!(read().unwrap(), expected);
        eprintln!(
            "membership_history_complete_work={cost} revisions=4 sparse_tuples=2 exact_one_short_zero_fresh=true"
        );
    }
    std::fs::remove_dir_all(path).unwrap();
}
