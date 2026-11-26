//! Fixture-dependent joint read controls, using a real SOURCE consumer capture.
use super::*;
use crate::test_scratch::Scratch;
use std::{fs, os::unix::fs::PermissionsExt, path::Path, process::Command, time::Instant};

#[test]
#[ignore = "requires FLOW_REPAIR_FIXTURE and FLOW_REPAIR_CLI generated from this source"]
fn accepted_member_observed_edge_cut_proof_and_joint_budget() {
    let fixture = std::env::var("FLOW_REPAIR_FIXTURE").unwrap();
    let cli = std::env::var("FLOW_REPAIR_CLI").unwrap();
    let fixture = Path::new(&fixture);
    let spec: Value =
        serde_json::from_slice(&fs::read(fixture.join("fixture.json")).unwrap()).unwrap();
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap();
    let scratch_parent = std::env::var_os("FLOW_NATIVE_TEST_FIXTURE_ROOT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let scratch = Scratch::in_dir(&scratch_parent, "repair-edge");
    let workspace = scratch.path().join("workspace");
    fs::create_dir(&workspace).unwrap();
    fs::set_permissions(&workspace, fs::Permissions::from_mode(0o700)).unwrap();
    for entry in fs::read_dir(fixture.join("workspace")).unwrap() {
        let entry = entry.unwrap();
        assert!(entry.file_type().unwrap().is_file());
        fs::copy(entry.path(), workspace.join(entry.file_name())).unwrap();
    }
    let request = &spec["coverage"];
    let old = Snapshot::open(&workspace, &p).unwrap();
    let before = old.repair_member_evidence(request, 0).unwrap();
    assert_eq!(before["membership"], "ACCEPTED");
    assert_eq!(
        before["coverage"]["covered"][0]["materialization_id"],
        spec["producer"]
    );
    assert_eq!(before["direct_observed_impact"]["consumers"], object!([]));
    let capture = scratch.path().join("capture.json");
    fs::write(&capture, serde_json::to_vec(&object!({"source_command_id":spec["source_intent"],"key":{"namespace":"demo","path":["consumer"]}})).unwrap()).unwrap();
    let output = Command::new(cli)
        .args(["asset", "capture"])
        .arg(&capture)
        .arg("--workspace")
        .arg(&workspace)
        .args([
            "--profile",
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../profiles/candidates/prepared-python-linux-dx008.json"
            ),
            "--candidate-profile",
            "--json",
            "--intent",
            "command:r128:0000000000000000000000000000b02e",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let receipt: Value = serde_json::from_slice(&output.stdout).unwrap();
    let consumer = &receipt["data"]["record"]["record_id"];
    assert!(consumer.is_string());
    assert_eq!(old.repair_member_evidence(request, 0).unwrap(), before);
    let current = Snapshot::open(&workspace, &p).unwrap();
    let after_capture = state(&current.connection).unwrap();
    let joined = current.repair_member_evidence(request, 0).unwrap();
    assert_eq!(
        joined["coverage"]["acceptance_event_id"],
        request["acceptance_event_id"]
    );
    assert_eq!(
        joined["coverage"]["read_cut"],
        joined["direct_observed_impact"]["read_cut"]
    );
    assert!(current.cut > old.cut);
    let edges = joined["direct_observed_impact"]["consumers"]
        .as_array()
        .unwrap();
    assert_eq!(edges.len(), 1);
    assert_eq!(&edges[0]["materialization_id"], consumer);
    assert_eq!(edges[0]["input_name"], "value");
    assert_eq!(edges[0]["producer_command_id"], spec["consumer_command"]);
    assert_eq!(
        edges[0]["proof"]["producer_command_id"],
        spec["producer_command"]
    );
    assert_eq!(edges[0]["proof"]["producer_task_path"], "produce");
    assert_eq!(edges[0]["proof"]["producer_output_name"], "result");
    let operation =
        read_operation::Operation::begin(&current.connection, &p, Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&current.connection);
    assert_eq!(current.repair_member_evidence(request, 0).unwrap(), joined);
    let cost = initial - read_operation::remaining_work(&current.connection);
    operation.finish(&current.connection, Ok(())).unwrap();
    for allowed in [cost, cost - 1, 0] {
        let operation =
            read_operation::Operation::begin(&current.connection, &p, Instant::now()).unwrap();
        read_operation::step(&current.connection, initial - allowed).unwrap();
        let result = current.repair_member_evidence(request, 0);
        if allowed == cost {
            assert_eq!(result, Ok(joined.clone()));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(
            operation.finish(&current.connection, Ok(())).is_ok(),
            allowed == cost
        );
    }
    assert_eq!(current.repair_member_evidence(request, 0).unwrap(), joined);
    let mut absent_acceptance = request.clone();
    absent_acceptance["acceptance_event_id"] =
        "acceptance:r128:00000000000000000000000000000000".into();
    assert_eq!(
        current.repair_member_evidence(&absent_acceptance, 0),
        Err(Error("PUBLICATION_ACCEPTANCE_NOT_FOUND"))
    );
    let bytes = canonical(&joined, &p).unwrap().len();
    for cap in [bytes, bytes - 1] {
        let mut limited = p.clone();
        limited.query_bytes = cap;
        let reader = Snapshot::open(&workspace, &limited).unwrap();
        let result = reader.repair_member_evidence(request, 0);
        if cap == bytes {
            assert_eq!(result, Ok(joined.clone()));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
    }
    let mut probe = Snapshot::open(&workspace, &p).unwrap();
    probe.connection = Connection::open(workspace.join("metadata.sqlite")).unwrap();
    probe
        .connection
        .execute_batch("SAVEPOINT repair_damage")
        .unwrap();
    assert_eq!(
        probe
            .connection
            .execute(
                "UPDATE task_completions SET body_digest=?1 WHERE command_id=?2",
                params![
                    format!("sha256:{}", "f".repeat(64)),
                    spec["consumer_command"].as_str().unwrap()
                ]
            )
            .unwrap(),
        1
    );
    assert_eq!(
        probe.repair_member_evidence(request, 0),
        Err(Error("CORRUPT_STORE"))
    );
    probe
        .connection
        .execute_batch("ROLLBACK TO repair_damage; RELEASE repair_damage")
        .unwrap();
    assert_eq!(probe.repair_member_evidence(request, 0).unwrap(), joined);
    assert_eq!(state(&current.connection).unwrap(), after_capture);
    assert_eq!(current.connection.total_changes(), 0);
}
