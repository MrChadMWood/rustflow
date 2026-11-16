use super::*;
use std::time::{Duration, Instant};

#[test]
fn external_preparation_retains_cut_work_scaling_deadline_and_reply_guards() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!("external-guards-{}", event_id("command").unwrap()));
    initialize(&path, "command:r128:00000000000000000000000000000001", &p).unwrap();
    {
        let mut store = Store::open(&path, &p).unwrap();
        let old = Snapshot::open(&path, &p).unwrap();
        let space = AssetPayload::parse(
            "partition_space",
            &object!({"axes":["tenant"],"members":[{"tenant":{"tag":"text","value":"a"}}]}),
            p.limits,
        )
        .unwrap()
        .record(p.limits)
        .unwrap();
        store
            .register_asset_record(
                &store.stamp(),
                "command:r128:00000000000000000000000000000002",
                &space,
            )
            .unwrap();
        let input = object!({"key":{"namespace":"test","path":["external"]},
            "reference":{"namespace":"sdk","account_scope":"local","resource_scope":"local","locator":"https://example.invalid/source","read_binding":"LOCATION_ONLY","version_id":null,"native_result_id":null,"schema_id":null,"observed_at_ms":"100","expires_at_ms":null,"integrity_digest":null,"observation_ids":[],"read_contract_id":null},
            "scope":{"name":["local"],"account_scope":"local","resource_scope":"local"},
            "partition":{"space_revision_id":space["record_id"],"values":{"tenant":{"tag":"text","value":"a"}}}});
        let intent = "command:r128:00000000000000000000000000000003";
        assert!(matches!(
            old.external_asset_proposal(intent, &input),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        ));
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let before = state(&store.connection).unwrap();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        let work = read_operation::remaining_work(&snapshot.connection);
        let proposal = snapshot.external_asset_proposal(intent, &input).unwrap();
        let cost = work - read_operation::remaining_work(&snapshot.connection);
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        for left in [cost, cost - 1, 0] {
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
            read_operation::step(&snapshot.connection, work - left).unwrap();
            let result = snapshot.external_asset_proposal(intent, &input);
            assert_eq!(result.is_ok(), left == cost);
            if left != cost {
                assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
            }
            assert_eq!(
                operation.finish(&snapshot.connection, result).is_ok(),
                left == cost
            );
            assert_eq!(state(&store.connection).unwrap(), before);
        }
        assert!(snapshot.external_asset_proposal(intent, &input).is_ok());
        let mut larger = input.clone();
        larger["reference"]["locator"] =
            Value::String(format!("https://example.invalid/{}", "a".repeat(128)));
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        let start = read_operation::remaining_work(&snapshot.connection);
        snapshot.external_asset_proposal(intent, &larger).unwrap();
        let larger_cost = start - read_operation::remaining_work(&snapshot.connection);
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        assert!(larger_cost > cost);
        let mut expired = Snapshot::open(&path, &p).unwrap();
        expired.opened_at = Instant::now()
            - Duration::from_millis(p.limit("reader_lifetime_ms").unwrap() as u64 + 1);
        assert!(matches!(
            expired.external_asset_proposal(intent, &input),
            Err(Error("ARTIFACT_DEADLINE"))
        ));
        // Synthetic maximum-width receipt is a size-bound witness only;
        // no registry write or successful publication is claimed here.
        let receipt = object!({"intent_id":intent,"record_id":proposal.members().last().unwrap().1["record_id"],"incarnation":proposal.incarnation(),"owner_generation":u64::MAX.to_string(),"committed_sequence":u64::MAX.to_string()});
        let mut invalid = receipt.clone();
        invalid["owner_generation"] = Value::String("0".into());
        assert_eq!(
            snapshot
                .external_asset_proposal(intent, &input)
                .unwrap()
                .into_reply(invalid),
            Err(Error("EXTERNAL_RECEIPT_MISMATCH"))
        );
        let reply = proposal.into_reply(receipt).unwrap();
        let mut exact = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        exact.query_bytes = canonical(&reply, &p).unwrap().len();
        assert!(
            Snapshot::open(&path, &exact)
                .unwrap()
                .external_asset_proposal(intent, &input)
                .is_ok()
        );
        exact.query_bytes -= 1;
        assert!(matches!(
            Snapshot::open(&path, &exact)
                .unwrap()
                .external_asset_proposal(intent, &input),
            Err(Error("RESOURCE_LIMIT"))
        ));
        assert_eq!(state(&store.connection).unwrap(), before);
        // Now establish actual births/receipts and measure the replay path,
        // including all four fact/birth proofs and actual receipt sizing.
        let proposal = snapshot.external_asset_proposal(intent, &input).unwrap();
        let mut actual_receipt = None;
        for (id, record) in proposal.members() {
            actual_receipt = Some(
                store
                    .register_asset_record(&store.stamp(), id, record)
                    .unwrap(),
            );
        }
        let actual_receipt = actual_receipt.unwrap();
        let actual_reply = proposal.into_reply(actual_receipt.clone()).unwrap();
        let replay = Snapshot::open(&path, &p).unwrap();
        let before = state(&store.connection).unwrap();
        let operation =
            read_operation::Operation::begin(&replay.connection, &p, Instant::now()).unwrap();
        let work = read_operation::remaining_work(&replay.connection);
        let result = replay.external_asset_proposal(intent, &input).unwrap();
        let cost = work - read_operation::remaining_work(&replay.connection);
        assert_eq!(result.original_receipt(), Some(&actual_receipt));
        operation.finish(&replay.connection, Ok(())).unwrap();
        for left in [cost, cost - 1, 0] {
            let operation =
                read_operation::Operation::begin(&replay.connection, &p, Instant::now()).unwrap();
            read_operation::step(&replay.connection, work - left).unwrap();
            let result = replay.external_asset_proposal(intent, &input);
            assert_eq!(result.is_ok(), left == cost);
            if left != cost {
                assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
            }
            assert_eq!(
                operation.finish(&replay.connection, result).is_ok(),
                left == cost
            );
            assert_eq!(state(&store.connection).unwrap(), before);
        }
        assert_eq!(
            replay
                .external_asset_proposal(intent, &input)
                .unwrap()
                .into_reply(actual_receipt.clone())
                .unwrap(),
            actual_reply
        );
        exact.query_bytes = canonical(&actual_reply, &p).unwrap().len();
        let result = Snapshot::open(&path, &exact)
            .unwrap()
            .external_asset_proposal(intent, &input)
            .unwrap();
        assert_eq!(result.into_reply(actual_receipt).unwrap(), actual_reply);
        exact.query_bytes -= 1;
        assert!(matches!(
            Snapshot::open(&path, &exact)
                .unwrap()
                .external_asset_proposal(intent, &input),
            Err(Error("RESOURCE_LIMIT"))
        ));
        assert_eq!(state(&store.connection).unwrap(), before);
    }
    std::fs::remove_dir_all(path).unwrap();
}
