use super::*;
use std::path::PathBuf;

#[test]
fn owned_scope_compaction_is_metered_atomic_and_restored_on_encoding_refusal() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!("compact-scope-{}", event_id("command").unwrap()));
    initialize(&path, &event_id("command").unwrap(), &p).unwrap();
    {
        let store = Store::open(&path, &p).unwrap();
        let original = object!({"context":{"workflow_scope":{
            "workflow_id":"workflow", "expiry_policy":{"record_id":"policy","payload":{"retained":"x".repeat(100)}},
            "plan":{"record_id":"plan","payload":{"retained":"y".repeat(100)}},
            "run":{"record_id":"run","payload":{"retained":"z".repeat(100)}}}},"retained":"value"});
        let required = ["policy", "plan", "run"]
            .iter()
            .map(|id| id.len() + 16)
            .sum::<usize>();
        for budget in [required, required - 1, 0] {
            let operation =
                read_operation::Operation::begin(&store.connection, &p, std::time::Instant::now())
                    .unwrap();
            let available = read_operation::remaining_work(&store.connection);
            read_operation::step(&store.connection, available - budget).unwrap();
            let mut candidate = original.clone();
            let result = compact_bytes(&store.connection, &p, &mut candidate);
            assert_eq!(candidate, original);
            if budget == required {
                let compact = json::parse(result.as_ref().unwrap(), p.limits).unwrap();
                assert_eq!(
                    compact["context"]["workflow_scope"]["plan"],
                    object!({"record_id":"plan"})
                );
                assert_eq!(compact["retained"], original["retained"]);
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            }
            assert_eq!(
                operation.finish(&store.connection, result).is_ok(),
                budget == required
            );
        }
        let mut short = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        short.payload["limits"]["transaction_batch_bytes"] = "1".into();
        let operation =
            read_operation::Operation::begin(&store.connection, &p, std::time::Instant::now())
                .unwrap();
        let mut candidate = original.clone();
        // This helper authenticates a historical compact representation. A
        // prospective write quota cannot replace its document admission bound.
        assert!(compact_bytes(&store.connection, &short, &mut candidate).is_ok());
        assert_eq!(candidate, original);
        short.limits.bytes = 1;
        assert_eq!(
            compact_bytes(&store.connection, &short, &mut candidate),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(candidate, original);
        operation.finish(&store.connection, Ok(())).unwrap();
    }
    std::fs::remove_dir_all(path).unwrap();
}
