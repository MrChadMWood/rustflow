//! Native development evidence checks. Never an independent product/release PASS.
use crate::{
    evidence,
    evidence_io::{self, EvidenceRoot},
    evidence_schema, evidence_writer,
};
use flow_model::Error;
use serde_json::json;
use std::{ffi::OsString, path::PathBuf, process::ExitCode};

pub fn entry(args: Vec<OsString>) -> ExitCode {
    let mut args = args.into_iter();
    let Some(operation) = args.next() else {
        return usage();
    };
    if operation == "coverage" {
        return crate::evidence_coverage::entry(args.collect());
    }
    if operation == "claims" {
        return crate::evidence_claims::entry(args.collect());
    }
    if operation != "check" && operation != "write" {
        return usage();
    }
    let mut record = None;
    let mut root = None;
    let mut expectation = None;
    let mut document = false;
    let mut out_dir = None;
    while let Some(flag) = args.next() {
        let slot = match flag.to_str() {
            Some("--record") => &mut record,
            Some("--evidence-root") => &mut root,
            Some("--expectation") => &mut expectation,
            Some("--out-dir") => &mut out_dir,
            Some("--document-fixture") if !document => {
                document = true;
                continue;
            }
            _ => return usage(),
        };
        if slot.is_some() {
            return usage();
        }
        let Some(path) = args.next() else {
            return usage();
        };
        *slot = Some(PathBuf::from(path));
    }
    let (Some(record_path), Some(root_path), Some(context_path)) = (record, root, expectation)
    else {
        return usage();
    };
    if operation == "write" {
        let Some(out_dir) = out_dir else {
            return usage();
        };
        return write_record(&record_path, &root_path, &context_path, &out_dir, document);
    }
    if out_dir.is_some() {
        return usage();
    }
    let mut structurally_valid = false;
    let mut level = serde_json::Value::Null;
    let mut verdict = serde_json::Value::Null;
    let result = (|| -> Result<(), Error> {
        let record = evidence_io::read_json(&record_path)?;
        evidence_schema::validate(&record)?;
        structurally_valid = true;
        level = record["evidence_level"].clone();
        verdict = record["verdict"].clone();
        let context = evidence_io::read_json(&context_path)?;
        evidence::check(
            &record,
            &context,
            &EvidenceRoot::open(&root_path)?,
            document,
        )
    })();
    println!(
        "{}",
        json!({"structurally_valid":structurally_valid,"joins_valid":result.is_ok(),"evidence_level":level,"verdict":verdict,
        "product_qualification_proven":false,"schema_sha256":evidence_schema::schema_sha256(),"error":result.as_ref().err().map(|error|error.0),
        "scope":if document {"DOCUMENT_FIXTURE_ONLY"}else {"NECESSARY_EVIDENCE_JOINS_ONLY"}})
    );
    ExitCode::from(if result.is_ok() { 0 } else { 1 })
}
fn usage() -> ExitCode {
    eprintln!(
        "usage: xtask evidence check|write --record PATH --evidence-root PATH --expectation PATH [--document-fixture] [--out-dir EXISTING_DIRECTORY]"
    );
    ExitCode::from(2)
}

fn write_record(
    record_path: &std::path::Path,
    root_path: &std::path::Path,
    context_path: &std::path::Path,
    out_dir: &std::path::Path,
    document: bool,
) -> ExitCode {
    let mut raw = None;
    let mut retained = None;
    let mut quarantine = None;
    let mut input_valid = None;
    let mut failure_phase = "OUTPUT_OPEN";
    let result = (|| -> Result<(), Error> {
        let output = EvidenceRoot::open(out_dir)?;
        failure_phase = "INPUT_VALIDATION";
        let validation = (|| -> Result<_, Error> {
            raw = Some(evidence_io::read_bytes(record_path, evidence_io::JSON_CAP)?);
            let record = evidence_io::parse(raw.as_ref().ok_or(Error("INVALID_EVIDENCE"))?)?;
            let context = evidence_io::read_json(context_path)?;
            let input = EvidenceRoot::open(root_path)?;
            evidence::check(&record, &context, &input, document)?;
            Ok((record, context, input))
        })();
        match validation {
            Ok((record, context, input)) => {
                input_valid = Some(true);
                failure_phase = "RETENTION";
                retained = Some(evidence_writer::retain(
                    &record, &context, &input, &output, document,
                )?);
                Ok(())
            }
            Err(error) => {
                input_valid = Some(false);
                if let Some(bytes) = &raw {
                    failure_phase = "QUARANTINE";
                    quarantine = Some(evidence_writer::quarantine(bytes, error, &output)?);
                    failure_phase = "INPUT_VALIDATION";
                }
                Err(error)
            }
        }
    })();
    println!(
        "{}",
        json!({"written":result.is_ok(),"receipt_path":retained,"quarantined":quarantine.is_some(),"quarantine_path":quarantine,
        "input_valid":input_valid,"failure_phase":if result.is_err() {Some(failure_phase)}else {None},
        "product_qualification_proven":false,"schema_sha256":evidence_schema::schema_sha256(),"error":result.as_ref().err().map(|error|error.0)})
    );
    ExitCode::from(if result.is_ok() { 0 } else { 1 })
}
