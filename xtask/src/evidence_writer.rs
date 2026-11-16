//! Materialize validated records; never execute their command or mint PASS data.
use crate::{
    evidence,
    evidence_io::{self, EvidenceRoot},
    evidence_schema,
};
use flow_model::{Error, Limits, identity};
use serde_json::{Value, json};

pub fn retain(
    record: &Value,
    context: &Value,
    input: &EvidenceRoot,
    output: &EvidenceRoot,
    document: bool,
) -> Result<String, Error> {
    evidence::check(record, context, input, document)?;
    let mut retained = record.clone();
    let entries = retained["raw_evidence"]
        .as_array()
        .ok_or(Error("INVALID_EVIDENCE"))?
        .clone();
    let mut retained_entries = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for mut entry in entries {
        let path = entry["path"].as_str().ok_or(Error("INVALID_EVIDENCE"))?;
        let cap = if entry["role"] == "supplement" {
            evidence_io::RAW_CAP
        } else {
            evidence_io::JSON_CAP
        };
        let bytes = input.read(path, cap)?;
        let digest = identity::blob_digest(&bytes)[7..].to_owned();
        if entry["sha256"] != digest || entry["size_bytes"].as_u64() != Some(bytes.len() as u64) {
            return Err(Error("EVIDENCE_CHANGED"));
        }
        let role = entry["role"]
            .as_str()
            .ok_or(Error("INVALID_EVIDENCE"))?
            .to_owned();
        if !seen.insert((role.clone(), digest.clone())) {
            continue;
        }
        // Equal bytes in different mandatory roles must not collapse into one
        // duplicate path, which the source checker correctly rejects.
        let extension = if role == "supplement" { "raw" } else { "json" };
        let name = format!("{digest}.{role}.{extension}");
        output.install(&name, &bytes)?;
        entry["path"] = name.into();
        retained_entries.push(entry);
    }
    retained["raw_evidence"] = retained_entries.into();
    evidence::check(&retained, context, output, document)?;
    let bytes = identity::canonical(
        &retained,
        Limits {
            bytes: evidence_io::JSON_CAP,
            depth: 32,
            nodes: 131072,
            integer_digits: 20,
        },
    )?;
    let name = format!("{}.receipt.json", &identity::blob_digest(&bytes)[7..]);
    output.install(&name, &bytes)?;
    Ok(name)
}
pub fn quarantine(raw: &[u8], reason: Error, output: &EvidenceRoot) -> Result<String, Error> {
    let digest = identity::blob_digest(raw)[7..].to_owned();
    let directory = output.quarantine_dir()?;
    let name = format!("{digest}.invalid.json");
    directory.install(&name, raw)?;
    let report = json!({"kind":"INVALID_EVIDENCE_INPUT","input_sha256":digest,"error":reason.0,
        "schema_sha256":evidence_schema::schema_sha256(),"product_qualification_proven":false});
    let bytes = serde_json::to_vec(&report).map_err(|_| Error("EVIDENCE_IO"))?;
    let report_name = format!(
        "{}.invalid-report.json",
        &identity::blob_digest(&bytes)[7..]
    );
    directory.install(&report_name, &bytes)?;
    Ok(format!("quarantine/{name}"))
}
