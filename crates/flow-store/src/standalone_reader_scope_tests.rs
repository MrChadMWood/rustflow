//! Passive native-reader controls over an inactive, hash-verified history copy.
use super::*;

#[derive(Clone, Copy, Debug)]
enum Reader {
    Plan,
    Map,
    Completion,
}

struct Targets {
    plan: Value,
    environment: Value,
    completion_id: String,
    completion: Value,
}

impl Targets {
    fn load(snapshot: &Snapshot<'_>) -> Self {
        let c = &snapshot.connection;
        let (id, bytes): (String, Vec<u8>) = c.query_row(
            "SELECT record_id,canonical_body FROM records WHERE domain='plan' ORDER BY record_id LIMIT 1",
            [], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        let payload = json::parse(&bytes, snapshot.profile.limits).unwrap();
        let environment_bytes: Vec<u8> = c
            .query_row(
                "SELECT canonical_body FROM records WHERE record_id=?1",
                [payload["environment_id"].as_str().unwrap()],
                |row| row.get(0),
            )
            .unwrap();
        let (completion_id, completion_bytes): (String, Vec<u8>) = c
            .query_row(
                "SELECT command_id,body FROM task_completions ORDER BY command_id LIMIT 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        Self {
            plan: object!({"schema_version":1,"record_type":"plan","record_id":id,"payload":payload}),
            environment: json::parse(&environment_bytes, snapshot.profile.limits).unwrap(),
            completion_id,
            completion: json::parse(&completion_bytes, snapshot.profile.limits).unwrap(),
        }
    }

    fn query(&self, snapshot: &Snapshot<'_>, reader: Reader) -> Result<Value, Error> {
        match reader {
            Reader::Plan => snapshot.inspect_plan_context(
                &self.plan,
                self.environment["interpreter_identity"].as_str().unwrap(),
                self.environment["interpreter_digest"].as_str().unwrap(),
                self.environment["abi"].as_str().unwrap(),
            ),
            Reader::Map => snapshot.inspect_source_map(
                self.plan["payload"]["source_map_id"].as_str().unwrap(),
                self.plan["payload"]["definition_id"].as_str().unwrap(),
            ),
            Reader::Completion => snapshot
                .task_completion(&self.completion_id)?
                .ok_or(Error("TASK_COMPLETION_NOT_FOUND")),
        }
    }

    fn assert_passive(&self, reader: Reader, value: &Value) {
        match reader {
            Reader::Plan => {
                assert_eq!(value["execution_authorized"], false);
                assert_eq!(value["status"], "PARTIAL_CONTEXT_INSPECTION");
            }
            Reader::Map => {
                assert_eq!(value["retained_bytes_verified"], true);
                assert_eq!(value["capture_policy_authorized"], false);
                assert_eq!(value["semantic_mapping_verified"], false);
            }
            Reader::Completion => assert_eq!(value, &self.completion),
        }
    }
}

fn narrowed_profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

#[test]
fn standalone_passive_readers_refuse_zero_work_then_recover_without_owner_activation() {
    let (_scratch, p, root, _) = fixture();
    let mut zero = narrowed_profile();
    zero.payload["limits"]["parser_work"] = "0".into();
    let mut snapshot = Snapshot::open(&root, &p).unwrap();
    let targets = Targets::load(&snapshot);
    let before = image(&snapshot.connection);
    let missing = "command:r128:ffffffffffffffffffffffffffffffff";
    let present: bool = snapshot
        .connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind='TASK_COMPLETED')",
            [missing],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!present);
    snapshot.profile = &zero;
    let results: Vec<_> = [Reader::Plan, Reader::Map, Reader::Completion]
        .into_iter()
        .map(|reader| (reader, targets.query(&snapshot, reader)))
        .collect();
    eprintln!(
        "standalone_reader_zero_work successes={:?}",
        results
            .iter()
            .map(|(reader, result)| (*reader, result.is_ok()))
            .collect::<Vec<_>>()
    );
    let missing_result = snapshot.task_completion(missing);
    eprintln!("standalone_reader_zero_work missing_completion={missing_result:?}");
    for (reader, result) in results {
        assert_eq!(result, Err(Error("RESOURCE_LIMIT")), "{reader:?}");
    }
    assert_eq!(missing_result, Err(Error("RESOURCE_LIMIT")));
    snapshot.profile = &p;
    assert_eq!(snapshot.task_completion(missing).unwrap(), None);
    for reader in [Reader::Plan, Reader::Map, Reader::Completion] {
        let value = targets.query(&snapshot, reader).unwrap();
        targets.assert_passive(reader, &value);
    }
    assert_eq!(image(&snapshot.connection), before);
    assert_eq!(snapshot.connection.total_changes(), 0);
}

#[test]
fn standalone_passive_readers_keep_snapshot_origin_expiry_and_early_validation() {
    let (_scratch, p, root, _) = fixture();
    let mut snapshot = Snapshot::open(&root, &p).unwrap();
    let targets = Targets::load(&snapshot);
    let before = image(&snapshot.connection);
    snapshot.opened_at = crate::deadline_clock::now()
        .checked_sub(std::time::Duration::from_millis(
            p.limit("reader_lifetime_ms").unwrap() as u64 + 1,
        ))
        .unwrap();
    let expected_plan_error = flow_model::plan::validate(&Value::Null, p.limits).unwrap_err();
    assert_ne!(expected_plan_error, Error("ARTIFACT_DEADLINE"));
    assert_eq!(
        snapshot.inspect_plan_context(&Value::Null, "", "", ""),
        Err(expected_plan_error)
    );
    assert_eq!(
        snapshot.task_completion("not-an-intent"),
        Err(Error("INVALID_INTENT"))
    );
    let results: Vec<_> = [Reader::Plan, Reader::Map, Reader::Completion]
        .into_iter()
        .map(|reader| (reader, targets.query(&snapshot, reader)))
        .collect();
    eprintln!(
        "standalone_reader_expired successes={:?}",
        results
            .iter()
            .map(|(reader, result)| (*reader, result.is_ok()))
            .collect::<Vec<_>>()
    );
    for (reader, result) in results {
        assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")), "{reader:?}");
    }
    assert_eq!(image(&snapshot.connection), before);
    assert_eq!(snapshot.connection.total_changes(), 0);
    let fresh = Snapshot::open(&root, &p).unwrap();
    for reader in [Reader::Plan, Reader::Map, Reader::Completion] {
        targets.assert_passive(reader, &targets.query(&fresh, reader).unwrap());
    }
}

#[test]
fn passive_readers_keep_inherited_exact_short_and_raw_refusals() {
    let (_scratch, p, root, _) = fixture();
    for reader in [Reader::Plan, Reader::Map, Reader::Completion] {
        let mut exact = narrowed_profile();
        let mut short = narrowed_profile();
        let mut snapshot = Snapshot::open(&root, &p).unwrap();
        let targets = Targets::load(&snapshot);
        let before_image = image(&snapshot.connection);
        let c = &snapshot.connection;
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let before = read_operation::remaining_work(c);
        let expected = targets.query(&snapshot, reader).unwrap();
        let used = before - read_operation::remaining_work(c);
        operation.finish(c, Ok(())).unwrap();
        targets.assert_passive(reader, &expected);
        assert!(used > 0);
        exact.payload["limits"]["parser_work"] = used.to_string().into();
        short.payload["limits"]["parser_work"] = (used - 1).to_string().into();
        for (bounded, success) in [(&short, false), (&exact, true)] {
            snapshot.profile = bounded;
            let c = &snapshot.connection;
            let operation = read_operation::Operation::begin(c, bounded, Instant::now()).unwrap();
            let result = targets.query(&snapshot, reader);
            if success {
                assert_eq!(operation.finish(c, result).unwrap(), expected);
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")), "{reader:?}");
                assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
            }
        }
        snapshot.profile = &p;
        assert_eq!(targets.query(&snapshot, reader).unwrap(), expected);
        assert_eq!(image(&snapshot.connection), before_image);
        assert_eq!(snapshot.connection.total_changes(), 0);
        eprintln!(
            "standalone_reader_exact {reader:?} work={used} one_short={}",
            used - 1
        );
    }
}
