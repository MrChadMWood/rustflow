use flow_inspect::{
    archive::{self, BudgetPolicy},
    report,
};
use flow_model::{Error, profile};
use std::io::{self, Write};

mod exact_fixture {
    use std::{fs, io::Read};

    pub(super) fn load() -> Vec<u8> {
        const INPUT: &str = "FLOW_ARCHIVE_100K_FIXTURE";
        const LEN: usize = 53_044;
        let path = std::env::var_os(INPUT).expect("missing FLOW_ARCHIVE_100K_FIXTURE");
        let metadata = fs::metadata(&path).expect("stat FLOW_ARCHIVE_100K_FIXTURE");
        assert!(metadata.is_file(), "{INPUT} must name a regular file");
        assert_eq!(metadata.len(), LEN as u64, "{INPUT} length");
        let file = fs::File::open(path).expect("open FLOW_ARCHIVE_100K_FIXTURE");
        let mut bytes = Vec::with_capacity(LEN + 1);
        file.take((LEN + 1) as u64)
            .read_to_end(&mut bytes)
            .expect("read FLOW_ARCHIVE_100K_FIXTURE");
        assert_eq!(bytes.len(), LEN, "{INPUT} length");
        assert_eq!(
            flow_model::identity::blob_digest(&bytes),
            "sha256:61ea676cc20972d97fd2f340039b6de3e3a3759dc196e722f2a1cfee9f34a6fc",
            "{INPUT} SHA-256"
        );
        bytes
    }
}

fn profile() -> profile::OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

#[test]
#[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
fn mismatched_frame_size_refuses_before_member_validation() {
    let p = profile();
    let mut fixture = exact_fixture::load();
    let (header, view) = fixture_parts(&fixture);
    assert!(!view.is_empty());
    let offset = 16 + header.len();
    fixture[offset..offset + 8].fill(0);
    assert_eq!(
        archive::read(&fixture[..], &p, BudgetPolicy::Development20261116),
        Err(Error("INVALID_ARCHIVE"))
    );
}

fn fixture_parts(fixture: &[u8]) -> (&[u8], &[u8]) {
    let header_len = u64::from_be_bytes(fixture[8..16].try_into().unwrap()) as usize;
    let offset = 16 + header_len;
    let view_len = u64::from_be_bytes(fixture[offset..offset + 8].try_into().unwrap()) as usize;
    (
        &fixture[16..offset],
        &fixture[offset + 8..offset + 8 + view_len],
    )
}

// Independent container resealing: negative controls must pass checksum gates.
fn resealed(fixture: &[u8], mut change: impl FnMut(&mut serde_json::Value)) -> Vec<u8> {
    use flow_model::identity;
    let p = profile();
    let (header, member) = fixture_parts(fixture);
    let mut manifest: serde_json::Value = serde_json::from_slice(header).unwrap();
    let mut view: serde_json::Value = serde_json::from_slice(member).unwrap();
    change(&mut view);
    let member = identity::canonical(&view, p.limits).unwrap();
    manifest["members"][0]["size"] = member.len().to_string().into();
    manifest["members"][0]["digest"] = identity::blob_digest(&member).into();
    manifest["source_workspace_id"] = view["workspace"]["workspace_id"].clone();
    manifest["source_incarnation"] = view["workspace"]["incarnation"].clone();
    manifest["capabilities"] = view["capabilities"].clone();
    manifest["required_records"] = serde_json::json!(
        view["records"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>()
    );
    let header = identity::canonical(&manifest, p.limits).unwrap();
    let mut bytes = b"LFAR1\r\n\x1a".to_vec();
    bytes.extend_from_slice(&(header.len() as u64).to_be_bytes());
    bytes.extend_from_slice(&header);
    bytes.extend_from_slice(&(member.len() as u64).to_be_bytes());
    bytes.extend_from_slice(&member);
    bytes.extend_from_slice(b"LFEND1\r\n");
    let hash = identity::blob_digest(&bytes);
    for pair in hash.as_bytes()[7..].as_chunks::<2>().0 {
        bytes.push(u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap());
    }
    bytes
}

#[test]
#[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
fn resealed_required_receipt_semantics_reject_at_portable_gates() {
    let p = profile();
    let fixture = exact_fixture::load();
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
        let bytes = resealed(&fixture, |view| match case {
            "foreign-workflow" => {
                view["terminal"]["workflow_id"] =
                    "command:r128:ffffffffffffffffffffffffffffffff".into()
            }
            "construction-digest-conflict" => {
                view["initial"]["construction"]["command"]["arguments"]["source"] =
                    "/unrelated/source.py".into();
            }
            "unknown-outcome" => {
                view["terminal"]["execution"] = "UNRECOGNIZED".into();
                view["capabilities"]["input_completeness"] = "UNKNOWN".into();
            }
            "null-workspace" => view["workspace"]["workspace_id"] = serde_json::Value::Null,
            "unknown-terminal-field" => view["terminal"]["future_required_semantics"] = true.into(),
            "unknown-initial-field" => view["initial"]["future_required_semantics"] = true.into(),
            "task-proposal-conflict" => {
                view["tasks"]["consume"]["execution"] = "FAILED".into();
                view["terminal"]["tasks"] = view["tasks"].clone();
            }
            "foreign-task-run" => {
                view["tasks"]["consume"]["run_id"] =
                    "run:r128:ffffffffffffffffffffffffffffffff".into();
                view["terminal"]["tasks"] = view["tasks"].clone();
            }
            "unknown-process-field" => {
                view["tasks"]["consume"]["process_receipt"]["future_required_semantics"] =
                    true.into();
                view["terminal"]["tasks"] = view["tasks"].clone();
            }
            _ => unreachable!(),
        });
        let expected = if case.starts_with("unknown-") && case != "unknown-outcome" {
            "INVALID_FIELDS"
        } else {
            "INVALID_ARCHIVE_SEMANTICS"
        };
        assert_eq!(
            archive::read(bytes.as_slice(), &p, BudgetPolicy::Development20261116),
            Err(Error(expected)),
            "{case}"
        );
    }
    assert!(
        archive::read(
            resealed(&fixture, |_| {}).as_slice(),
            &p,
            BudgetPolicy::Development20261116
        )
        .is_ok()
    );
}

#[test]
#[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
fn every_declared_record_domain_has_closed_payload_semantics() {
    let p = profile();
    let fixture = exact_fixture::load();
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
        let bytes = resealed(&fixture, |view| {
            let records = view["records"].as_object_mut().unwrap();
            let original = records
                .values()
                .find(|r| r["record_type"] == domain)
                .unwrap()
                .clone();
            let mut invalid = original.clone();
            invalid["payload"]["unknown_required_semantics"] = true.into();
            let id = if original["record_id"].as_str().unwrap().contains(":r128:") {
                original["record_id"].as_str().unwrap().to_owned()
            } else {
                flow_model::identity::content_id(domain, &invalid["payload"], p.limits).unwrap()
            };
            invalid["record_id"] = id.clone().into();
            records.insert(id, invalid);
        });
        let error =
            archive::read(bytes.as_slice(), &p, BudgetPolicy::Development20261116).unwrap_err();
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
#[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
fn retained_native_fixture_roundtrips_and_regenerates_escaped_report() {
    let p = profile();
    let fixture = exact_fixture::load();
    let view = archive::read(fixture.as_slice(), &p, BudgetPolicy::Development20261116).unwrap();
    assert_eq!(view["terminal"]["execution"], "SUCCEEDED");
    assert_eq!(view["capabilities"]["logical_replay"], "UNAVAILABLE");
    assert_eq!(view["capabilities"]["captured_sources"], "UNAVAILABLE");
    let mut encoded = Vec::new();
    let size = archive::write(
        &mut encoded,
        &view,
        &p,
        BudgetPolicy::Development20261116,
        &mut [],
    )
    .unwrap();
    assert_eq!(size, encoded.len());
    assert_eq!(encoded, fixture);
    let mut one = Vec::new();
    let mut two = Vec::new();
    report::write(&mut one, &view, &p).unwrap();
    report::write(
        &mut two,
        &archive::read(encoded.as_slice(), &p, BudgetPolicy::Development20261116).unwrap(),
        &p,
    )
    .unwrap();
    assert_eq!(one, two);
    assert!(one.windows(b"<table>".len()).any(|s| s == b"<table>"));
    assert!(!one.windows(b"<script".len()).any(|s| s == b"<script"));
    let mut hostile = view.clone();
    hostile["capability_reasons"]
        .as_array_mut()
        .unwrap()
        .push("<script>alert('data')</script>&".into());
    let mut escaped = Vec::new();
    report::write(&mut escaped, &hostile, &p).unwrap();
    assert!(!escaped.windows(b"<script".len()).any(|s| s == b"<script"));
    assert!(
        escaped
            .windows(b"&lt;script&gt;".len())
            .any(|s| s == b"&lt;script&gt;")
    );
    let mut output = Vec::new();
    assert_eq!(
        archive::write(&mut output, &view, &p, BudgetPolicy::SourceProfile, &mut []),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert!(output.is_empty());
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
#[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
fn injected_enospc_and_interruption_never_leave_a_complete_transport() {
    let p = profile();
    let fixture = exact_fixture::load();
    let view = archive::read(fixture.as_slice(), &p, BudgetPolicy::Development20261116).unwrap();
    for after in [0, 8, 16, 1024, fixture.len() - 33, fixture.len() - 1] {
        let mut output = Exhausted {
            bytes: Vec::new(),
            remaining: after,
        };
        assert_eq!(
            archive::write(
                &mut output,
                &view,
                &p,
                BudgetPolicy::Development20261116,
                &mut []
            ),
            Err(Error("ARCHIVE_IO"))
        );
        assert_eq!(output.bytes.len(), after);
        assert!(
            archive::read(
                output.bytes.as_slice(),
                &p,
                BudgetPolicy::Development20261116
            )
            .is_err()
        );
    }
    let mut output = Vec::new();
    assert_eq!(
        archive::write_with_final_check(
            &mut output,
            &view,
            &p,
            BudgetPolicy::Development20261116,
            &mut [],
            || Err(Error("ARTIFACT_DEADLINE"))
        ),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert!(archive::read(output.as_slice(), &p, BudgetPolicy::Development20261116).is_err());
}

#[test]
#[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
fn mandatory_metadata_and_reproduction_claims_are_checked_before_output() {
    let p = profile();
    let fixture = exact_fixture::load();
    let view = archive::read(fixture.as_slice(), &p, BudgetPolicy::Development20261116).unwrap();
    let mut forged = view.clone();
    forged["capabilities"]["logical_replay"] = "AVAILABLE".into();
    let mut output = Vec::new();
    assert_eq!(
        archive::write(
            &mut output,
            &forged,
            &p,
            BudgetPolicy::Development20261116,
            &mut []
        ),
        Err(Error("INVALID_ARCHIVE_CAPABILITIES"))
    );
    assert!(output.is_empty());
    let mut missing = view.clone();
    let id = missing["initial"]["construction"]["definition"]["record_id"]
        .as_str()
        .unwrap()
        .to_owned();
    missing["records"].as_object_mut().unwrap().remove(&id);
    assert_eq!(
        archive::write(
            &mut output,
            &missing,
            &p,
            BudgetPolicy::Development20261116,
            &mut []
        ),
        Err(Error("ARCHIVE_INTEGRITY"))
    );
    assert!(output.is_empty());
}

#[test]
#[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
fn closed_scope_refuses_branch_effect_expansion_reuse_and_absent_null_fields() {
    // Only the scope predicate is under test here. Decode the trusted test data
    // directly; the roundtrip test still requires the metered archive reader.
    let fixture = exact_fixture::load();
    let (_, member) = fixture_parts(&fixture);
    let view: serde_json::Value = serde_json::from_slice(member).unwrap();
    let command = &view["initial"]["command"];
    let definition = &view["initial"]["construction"]["definition"];
    assert_closed_scope(command, definition);
}

fn assert_closed_scope(command: &serde_json::Value, definition: &serde_json::Value) {
    assert_eq!(
        flow_model::archive::validate_scope(command, definition, false, false),
        Ok(())
    );
    assert_eq!(
        flow_model::archive::validate_scope(command, definition, true, false),
        Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"))
    );
    assert_eq!(
        flow_model::archive::validate_scope(command, definition, false, true),
        Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"))
    );
    for change in ["branch", "effect", "expansion", "missing"] {
        let mut candidate = definition.clone();
        match change {
            "branch" => {
                candidate["payload"]["tasks"][0]["branch_contract_id"] = "contract:declared".into()
            }
            "effect" => {
                candidate["payload"]["tasks"][0]["effect_contract"]["kind"] = "MANAGED".into()
            }
            "expansion" => candidate["payload"]["keyed_expansions"] = serde_json::json!([]),
            "missing" => {
                candidate["payload"]["tasks"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("mapping_id");
            }
            _ => unreachable!(),
        }
        // Scope-classifier control, not a forged native-record authority test.
        assert_eq!(
            flow_model::archive::validate_scope(command, &candidate, false, false),
            Err(Error("UNSUPPORTED_ARCHIVE_SCOPE")),
            "{change}"
        );
    }
}

#[test]
fn synthetic_manifest_distinguishes_size_mismatch_from_missing_member() {
    let p = profile();
    let member = b"{}";
    let header = flow_model::identity::canonical(
        &serde_json::json!({
            "schema_version": 1,
            "scope": "ordinary-workflow/1",
            "budget_policy": "source-profile",
            "source_profile_id": p.profile_id,
            "members": [{"path": "records/view.json", "size": "2",
                         "digest": flow_model::identity::blob_digest(member)}],
            "source_workspace_id": null,
            "source_incarnation": null,
            "read_cut": null,
            "capabilities": {},
            "required_records": [],
            "capture_policy": {},
            "payload_inventory": [],
        }),
        p.limits,
    )
    .unwrap();
    let mut bytes = b"LFAR1\r\n\x1a".to_vec();
    bytes.extend_from_slice(&(header.len() as u64).to_be_bytes());
    bytes.extend_from_slice(&header);
    for (size, error) in [(2u64, "ARCHIVE_INCOMPLETE"), (0, "INVALID_ARCHIVE")] {
        let mut framed = bytes.clone();
        framed.extend_from_slice(&size.to_be_bytes());
        assert_eq!(
            archive::read(framed.as_slice(), &p, BudgetPolicy::SourceProfile),
            Err(Error(error))
        );
    }
}

#[test]
fn report_escapes_synthetic_data_in_table_and_canonical_view() {
    let p = profile();
    let view = serde_json::json!({
        "workflow_id": "command:r128:00000000000000000000000000000001",
        "terminal": {"execution": "SUCCEEDED"},
        "initial": {"task_commands": {"<script>&": "command:r128:00000000000000000000000000000002"}},
        "tasks": {"<script>&": {"execution": "SUCCEEDED", "outputs": {}}},
        "payloads": [],
        "capability_reasons": ["</pre><script>alert('data')</script>&"],
    });
    let render = || {
        let mut output = Vec::new();
        report::write(&mut output, &view, &p).unwrap();
        String::from_utf8(output).unwrap()
    };
    let output = render();
    assert_eq!(output, render());
    assert!(output.contains("<tr><td>&lt;script&gt;&amp;</td>"));
    assert!(output.contains("&lt;/pre&gt;&lt;script&gt;alert('data')&lt;/script&gt;&amp;"));
    assert!(!output.contains("<script"));
}

#[test]
fn closed_scope_classifies_synthetic_requests() {
    // Exercise the predicate only, not record identity or native authority.
    let command = serde_json::json!({"arguments": {"targets": ["task"]}});
    let definition = serde_json::json!({"payload": {
        "component_lock_ids": [],
        "construction_observation_ids": [],
        "partition_policy_ids": [],
        "schedule_id": null,
        "tasks": [{
            "control_rule": "all_success",
            "implementation": {"kind": "python"},
            "effect_contract": {"kind": "PURE"},
            "required_validator_ids": [],
            "mapping_id": null,
            "partition_policy_id": null,
            "branch_contract_id": null,
            "continuation_contract_id": null,
            "bindings": {"x": {"kind": "literal"}}
        }],
    }});
    assert_closed_scope(&command, &definition);
}
