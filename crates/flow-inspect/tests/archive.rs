use flow_inspect::{
    archive::{self, BudgetPolicy},
    report,
};
use flow_model::{Error, profile};
use std::io::{self, Write};

const FIXTURE: &[u8] = include_bytes!("../../../tests/fixtures/archive/native-ordinary.lfar");

#[test]
fn retained_native_fixture_roundtrips_and_regenerates_escaped_report() {
    let p = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let view = archive::read(FIXTURE, &p, BudgetPolicy::Development20261116).unwrap();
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
    assert_eq!(encoded, FIXTURE);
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
fn injected_enospc_and_interruption_never_leave_a_complete_transport() {
    let p = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let view = archive::read(FIXTURE, &p, BudgetPolicy::Development20261116).unwrap();
    for after in [0, 8, 16, 1024, FIXTURE.len() - 33, FIXTURE.len() - 1] {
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
fn mandatory_metadata_and_reproduction_claims_are_checked_before_output() {
    let p = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let view = archive::read(FIXTURE, &p, BudgetPolicy::Development20261116).unwrap();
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
fn closed_scope_refuses_branch_effect_expansion_reuse_and_absent_null_fields() {
    let p = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let view = archive::read(FIXTURE, &p, BudgetPolicy::Development20261116).unwrap();
    let command = &view["initial"]["command"];
    let definition = &view["initial"]["construction"]["definition"];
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
