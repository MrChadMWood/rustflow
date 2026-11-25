//! Separate reachable-profile counterparts; original archive.rs/100k obligations
//! are unchanged. Both fixtures were exported from genuinely native workspaces
//! initialized with the unchanged builder-linux-dx008 profile; see fixture note.
use flow_inspect::archive::{self, BudgetPolicy};
use flow_model::{Error, identity, profile};
use serde_json::{Value, json};
use std::io::{self, Write};

const ORDINARY: &[u8] = include_bytes!("../../../tests/fixtures/archive/native-ordinary-200k.lfar");
const FAILED: &[u8] = include_bytes!("../../../tests/fixtures/archive/native-failed-200k.lfar");
const BUDGET: BudgetPolicy = BudgetPolicy::Development20261116;

fn profile() -> profile::OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap()
}

// Fresh private copies, independent LFAR resealing. No profile identity changes.
fn resealed(input: &[u8], change: impl FnOnce(&mut Value)) -> Vec<u8> {
    resealed_manifest(input, change, |_| {})
}

fn resealed_manifest(
    input: &[u8],
    change: impl FnOnce(&mut Value),
    change_manifest: impl FnOnce(&mut Value),
) -> Vec<u8> {
    let p = profile();
    let length = u64::from_be_bytes(input[8..16].try_into().unwrap()) as usize;
    let mut manifest: Value = serde_json::from_slice(&input[16..16 + length]).unwrap();
    let offset = 16 + length;
    let length = u64::from_be_bytes(input[offset..offset + 8].try_into().unwrap()) as usize;
    let mut view: Value = serde_json::from_slice(&input[offset + 8..offset + 8 + length]).unwrap();
    change(&mut view);
    let body = identity::canonical(&view, p.limits).unwrap();
    manifest["members"][0]["size"] = body.len().to_string().into();
    manifest["members"][0]["digest"] = identity::blob_digest(&body).into();
    manifest["source_workspace_id"] = view["workspace"]["workspace_id"].clone();
    manifest["source_incarnation"] = view["workspace"]["incarnation"].clone();
    manifest["capabilities"] = view["capabilities"].clone();
    manifest["required_records"] = json!(
        view["records"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>()
    );
    change_manifest(&mut manifest);
    let header = identity::canonical(&manifest, p.limits).unwrap();
    let mut bytes = b"LFAR1\r\n\x1a".to_vec();
    bytes.extend((header.len() as u64).to_be_bytes());
    bytes.extend(header);
    bytes.extend((body.len() as u64).to_be_bytes());
    bytes.extend(body);
    bytes.extend(b"LFEND1\r\n");
    let digest = identity::blob_digest(&bytes);
    bytes.extend(
        (7..digest.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&digest[i..i + 2], 16).unwrap()),
    );
    bytes
}

fn read(input: &[u8]) -> Result<Value, Error> {
    archive::read(input, &profile(), BUDGET)
}

#[test]
fn required_record_ids_match_exact_order_length_and_string_type() {
    assert!(read(ORDINARY).is_ok());
    for case in ["swap", "truncate", "replace", "number"] {
        let bytes = resealed_manifest(
            ORDINARY,
            |_| {},
            |manifest| {
                let ids = manifest["required_records"].as_array_mut().unwrap();
                assert!(ids.len() >= 2);
                match case {
                    "swap" => ids.swap(0, 1),
                    "truncate" => {
                        ids.pop();
                    }
                    "replace" => ids[0] = ids[1].clone(),
                    "number" => ids[0] = json!(1),
                    _ => unreachable!(),
                }
            },
        );
        assert_eq!(read(&bytes), Err(Error("ARCHIVE_INTEGRITY")), "{case}");
    }
}

#[test]
fn native_200k_nine_receipt_relations_reach_original_named_gates() {
    assert_eq!(
        read(ORDINARY).unwrap()["terminal"]["execution"],
        "SUCCEEDED"
    );
    for case in [
        "foreign-workflow",
        "unknown-outcome",
        "null-workspace",
        "unknown-terminal-field",
        "task-proposal-conflict",
        "foreign-task-run",
        "unknown-process-field",
        "unknown-initial-field",
        "construction-digest-conflict",
    ] {
        let bytes = resealed(ORDINARY, |view| match case {
            "foreign-workflow" => {
                view["terminal"]["workflow_id"] =
                    "command:r128:ffffffffffffffffffffffffffffffff".into()
            }
            "unknown-outcome" => {
                view["terminal"]["execution"] = "UNRECOGNIZED".into();
                view["capabilities"]["input_completeness"] = "UNKNOWN".into();
            }
            "null-workspace" => view["workspace"]["workspace_id"] = Value::Null,
            "unknown-terminal-field" => view["terminal"]["future_required_semantics"] = true.into(),
            "unknown-initial-field" => view["initial"]["future_required_semantics"] = true.into(),
            "construction-digest-conflict" => {
                view["initial"]["construction"]["command"]["arguments"]["source"] =
                    "/unrelated/source.py".into()
            }
            "task-proposal-conflict" | "foreign-task-run" | "unknown-process-field" => {
                match case {
                    "task-proposal-conflict" => {
                        view["tasks"]["consume"]["execution"] = "FAILED".into()
                    }
                    "foreign-task-run" => {
                        view["tasks"]["consume"]["run_id"] =
                            "run:r128:ffffffffffffffffffffffffffffffff".into()
                    }
                    _ => {
                        view["tasks"]["consume"]["process_receipt"]["future_required_semantics"] =
                            true.into()
                    }
                }
                view["terminal"]["tasks"] = view["tasks"].clone();
            }
            _ => unreachable!(),
        });
        let expected = if case.starts_with("unknown-") && case != "unknown-outcome" {
            "INVALID_FIELDS"
        } else {
            "INVALID_ARCHIVE_SEMANTICS"
        };
        let actual = read(&bytes).unwrap_err();
        eprintln!("receipt/{case}: {}", actual.0);
        assert_eq!(actual, Error(expected), "{case}");
    }
    assert!(read(&resealed(ORDINARY, |_| {})).is_ok());
}

#[test]
fn native_200k_all_fourteen_record_domains_reach_closed_semantics() {
    assert!(read(ORDINARY).is_ok());
    for domain in [
        "result",
        "policy",
        "candidate",
        "acceptance",
        "run",
        "attempt",
        "segment",
        "plan",
        "fingerprint",
        "definition",
        "environment",
        "source_snapshot",
        "source_map",
        "profile",
    ] {
        let bytes = resealed(ORDINARY, |view| {
            let records = view["records"].as_object_mut().unwrap();
            let mut invalid = records
                .values()
                .find(|r| r["record_type"] == domain)
                .unwrap()
                .clone();
            invalid["payload"]["unknown_required_semantics"] = true.into();
            let old = invalid["record_id"].as_str().unwrap();
            let id = if old.contains(":r128:") {
                old.to_owned()
            } else {
                identity::content_id(domain, &invalid["payload"], profile().limits).unwrap()
            };
            invalid["record_id"] = id.clone().into();
            records.insert(id, invalid);
        });
        let error = read(&bytes).unwrap_err();
        eprintln!("domain/{domain}: {}", error.0);
        assert!(
            matches!(
                error.0,
                "INVALID_FIELDS"
                    | "INVALID_RECORD"
                    | "INVALID_ARCHIVE_SEMANTICS"
                    | "EXECUTION_POLICY_PROFILE_MISMATCH"
                    | "CAPTURE_POLICY_PROFILE_MISMATCH"
            ),
            "{domain}: {error:?}"
        );
    }
}

#[test]
fn native_failed_diagnostic_is_bound_to_exact_task_source() {
    let intact = read(FAILED).unwrap();
    assert_eq!(intact["terminal"]["execution"], "FAILED");
    let fields = &intact["tasks"]["consume"]["completion_proposal"]["payload"]["entries"]["failure"]
        ["entries"];
    assert_eq!(fields["kind"]["value"], "USER_EXCEPTION");
    assert_eq!(fields["exception_type"]["value"], "ValueError");
    assert_eq!(
        fields["captured_source_id"]["value"],
        intact["initial"]["construction"]["bindings"]["source_id"]
    );
    let foreign = read(ORDINARY).unwrap();
    let foreign_id = foreign["initial"]["construction"]["bindings"]["source_id"]
        .as_str()
        .unwrap();
    assert_ne!(
        foreign_id,
        intact["initial"]["construction"]["bindings"]["source_id"]
    );
    for (case, expected) in [
        ("absent-foreign-source", "TASK_FAILURE_SOURCE_MISMATCH"),
        ("present-foreign-source", "INVALID_ARCHIVE_SEMANTICS"),
        (
            "missing-required-source-record",
            "ARCHIVE_REFERENCE_UNAVAILABLE",
        ),
        ("missing-diagnostic-source", "INVALID_FIELDS"),
        ("null-diagnostic-source", "INVALID_FIELDS"),
    ] {
        let bytes = resealed(FAILED, |view| {
            let actual = view["initial"]["construction"]["bindings"]["source_id"]
                .as_str()
                .unwrap()
                .to_owned();
            match case {
                "missing-required-source-record" => {
                    view["records"].as_object_mut().unwrap().remove(&actual);
                }
                "present-foreign-source" => {
                    view["records"][foreign_id] = foreign["records"][foreign_id].clone();
                }
                _ => (),
            }
            let proposal = &mut view["tasks"]["consume"]["completion_proposal"];
            let diagnostic = &mut proposal["payload"]["entries"]["failure"]["entries"];
            match case {
                "absent-foreign-source" => {
                    diagnostic["captured_source_id"]["value"] =
                        format!("source_snapshot:sha256:{}", "f".repeat(64)).into()
                }
                "present-foreign-source" => {
                    diagnostic["captured_source_id"]["value"] = foreign_id.into()
                }
                "missing-diagnostic-source" => {
                    diagnostic
                        .as_object_mut()
                        .unwrap()
                        .remove("captured_source_id");
                }
                "null-diagnostic-source" => {
                    diagnostic["captured_source_id"] = json!({"tag":"null"})
                }
                _ => (),
            }
            let digest =
                identity::blob_digest(&identity::canonical(proposal, profile().limits).unwrap());
            view["tasks"]["consume"]["completion_digest"] = digest.into();
            view["terminal"]["tasks"] = view["tasks"].clone();
        });
        let actual = read(&bytes).unwrap_err();
        eprintln!("failure/{case}: {}", actual.0);
        assert_eq!(actual, Error(expected), "{case}");
    }
    assert_eq!(read(&resealed(FAILED, |_| {})).unwrap(), intact);
}

struct Exhausted {
    bytes: Vec<u8>,
    remaining: usize,
}
impl Write for Exhausted {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.remaining == 0 {
            return Err(io::Error::from_raw_os_error(28));
        }
        let n = self.remaining.min(bytes.len());
        self.bytes.extend_from_slice(&bytes[..n]);
        self.remaining -= n;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn native_200k_incomplete_writer_seal_and_final_liveness_gates() {
    let p = profile();
    let view = read(ORDINARY).unwrap();
    let mut complete = Vec::new();
    archive::write(&mut complete, &view, &p, BUDGET, &mut []).unwrap();
    assert_eq!(complete, ORDINARY);
    for after in [0, 8, 16, 1024, ORDINARY.len() - 33, ORDINARY.len() - 1] {
        let mut output = Exhausted {
            bytes: Vec::new(),
            remaining: after,
        };
        assert_eq!(
            archive::write(&mut output, &view, &p, BUDGET, &mut []),
            Err(Error("ARCHIVE_IO"))
        );
        assert_eq!(output.bytes.len(), after);
        let error = read(&output.bytes).unwrap_err();
        eprintln!(
            "writer/after-{after}: ARCHIVE_IO; incomplete-read={}",
            error.0
        );
    }
    let mut output = Vec::new();
    let mut reached = false;
    assert_eq!(
        archive::write_with_final_check(&mut output, &view, &p, BUDGET, &mut [], || {
            reached = true;
            Err(Error("ARTIFACT_DEADLINE"))
        }),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert!(reached);
    assert_eq!(output, ORDINARY[..ORDINARY.len() - 40]);
    assert!(read(&output).is_err());
    eprintln!("writer/final-source-liveness: ARTIFACT_DEADLINE; seal absent");
    output.clear();
    archive::write_with_final_check(&mut output, &view, &p, BUDGET, &mut [], || Ok(())).unwrap();
    assert_eq!(read(&output).unwrap(), view);
}
