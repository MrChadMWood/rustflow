//! Public claim mapping and selected receipt joins. Never approves public claims.
use crate::{
    evidence,
    evidence_io::{self, EvidenceRoot},
    evidence_selection,
};
use flow_model::{Error, value::exact_fields};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    path::PathBuf,
    process::ExitCode,
};

pub fn entry(args: Vec<OsString>) -> ExitCode {
    let mut args = args.into_iter();
    let (mut claims, mut selection, mut root) = (None, None, None);
    while let Some(flag) = args.next() {
        let slot = match flag.to_str() {
            Some("--claims") => &mut claims,
            Some("--selection") => &mut selection,
            Some("--evidence-root") => &mut root,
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
    let (Some(claims), Some(selection), Some(root)) = (claims, selection, root) else {
        return usage();
    };
    let result = (|| {
        check(
            &evidence_io::read_json(&claims)?,
            &evidence_io::read_json(&selection)?,
            &EvidenceRoot::open(&root)?,
        )
    })();
    let report = match &result {
        Ok(claims) => json!({"joins_valid":true,"claims":claims,"error":null}),
        Err(error) => json!({"joins_valid":false,"error":error.0}),
    };
    let mut report = report;
    report["product_qualification_proven"] = json!(false);
    report["release_accepted"] = json!(false);
    report["source_authenticity_proven"] = json!(false);
    report["scope"] = json!("NECESSARY_PUBLIC_CLAIM_JOINS_ONLY");
    println!("{report}");
    ExitCode::from(if result.is_ok() { 0 } else { 1 })
}

fn usage() -> ExitCode {
    eprintln!("usage: xtask evidence claims --claims PATH --selection PATH --evidence-root PATH");
    ExitCode::from(2)
}
fn fields(value: &Value, names: &[&str]) -> Result<(), Error> {
    exact_fields(value.as_object().ok_or(Error("INVALID_CLAIMS"))?, names)
        .map_err(|_| Error("INVALID_CLAIMS"))
}
fn text(value: &Value) -> Result<&str, Error> {
    value
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or(Error("INVALID_CLAIMS"))
}
fn strings(value: &Value) -> Result<BTreeSet<&str>, Error> {
    let values = value.as_array().ok_or(Error("INVALID_CLAIMS"))?;
    if values.is_empty() {
        return Err(Error("INVALID_CLAIMS"));
    }
    let mut result = BTreeSet::new();
    for value in values {
        if !result.insert(text(value)?) {
            return Err(Error("INVALID_CLAIMS"));
        }
    }
    Ok(result)
}

fn check(document: &Value, selection: &Value, root: &EvidenceRoot) -> Result<Vec<Value>, Error> {
    fields(document, &["schema_version", "release_qualified", "claims"])?;
    if document["schema_version"] != 1 {
        return Err(Error("INVALID_CLAIMS"));
    }
    if document["release_qualified"] != false {
        return Err(Error("RELEASE_GATE_REQUIRED"));
    }
    evidence_selection::validate(selection)?;
    let rows: Value =
        serde_json::from_str(evidence::REGISTRY).map_err(|_| Error("INVALID_AUTHORITY"))?;
    let mut registry = BTreeMap::new();
    for row in rows.as_array().ok_or(Error("INVALID_AUTHORITY"))? {
        let id = row["requirement_id"]
            .as_str()
            .ok_or(Error("INVALID_AUTHORITY"))?;
        if registry.insert(id, row).is_some() {
            return Err(Error("INVALID_AUTHORITY"));
        }
    }
    let claims = document["claims"]
        .as_array()
        .ok_or(Error("INVALID_CLAIMS"))?;
    if claims.is_empty() || claims.len() > 256 {
        return Err(Error("INVALID_CLAIMS"));
    }
    let mut ids = BTreeSet::new();
    let mut remaining = evidence_io::TOTAL_CAP;
    let mut receipt_count = 0usize;
    let mut reports = Vec::new();
    for claim in claims {
        fields(
            claim,
            &[
                "claim_id",
                "status",
                "description",
                "requirement_ids",
                "verification_cases",
                "selected_profiles",
                "qualification_receipts",
                "limitations",
            ],
        )?;
        let id = text(&claim["claim_id"])?;
        if !ids.insert(id) {
            return Err(Error("INVALID_CLAIMS"));
        }
        text(&claim["description"])?;
        strings(&claim["limitations"])?;
        let status = text(&claim["status"])?;
        if !["IMPLEMENTED_NOT_QUALIFIED", "QUALIFIED"].contains(&status) {
            return Err(Error("INVALID_CLAIMS"));
        }
        let requirements = strings(&claim["requirement_ids"])?;
        let cases = strings(&claim["verification_cases"])?;
        let mut expected_cases = BTreeSet::new();
        for requirement in &requirements {
            let row = registry
                .get(requirement)
                .ok_or(Error("INVALID_CLAIM_MAPPING"))?;
            if row["priority"] != "MANDATORY" {
                return Err(Error("INVALID_CLAIM_MAPPING"));
            }
            expected_cases.insert(text(&row["verification_case"])?);
        }
        if cases != expected_cases {
            return Err(Error("INVALID_CLAIM_MAPPING"));
        }
        let profiles = strings(&claim["selected_profiles"])?;
        if profiles.len() != 1 || !profiles.contains(text(&selection["profile"])?) {
            return Err(Error("CLAIM_SELECTION_MISMATCH"));
        }
        let entries = claim["qualification_receipts"]
            .as_array()
            .ok_or(Error("INVALID_CLAIMS"))?;
        receipt_count = receipt_count
            .checked_add(entries.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if receipt_count > 512 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut evidenced = BTreeSet::new();
        let mut verdicts = Vec::new();
        for entry in entries {
            fields(entry, &["record", "expectation"])?;
            let record = evidence_io::read_budgeted_json(root, &entry["record"], &mut remaining)?;
            let context =
                evidence_io::read_budgeted_json(root, &entry["expectation"], &mut remaining)?;
            if evidence_selection::FIELDS
                .iter()
                .any(|key| context[key] != selection[key])
            {
                return Err(Error("CLAIM_SELECTION_MISMATCH"));
            }
            evidence::check_with_budget(&record, &context, root, false, &mut remaining)?;
            let requirement = text(&record["requirement_id"])?;
            if !requirements.contains(requirement) || !evidenced.insert(requirement.to_owned()) {
                return Err(Error("INVALID_CLAIM_MAPPING"));
            }
            verdicts.push(json!({"requirement_id":requirement,"verdict":record["verdict"]}));
            if status == "QUALIFIED" && record["verdict"] != "PASS" {
                return Err(Error("CLAIM_EVIDENCE_INCOMPLETE"));
            }
        }
        if status == "QUALIFIED" {
            if evidenced.len() != requirements.len() {
                return Err(Error("CLAIM_EVIDENCE_INCOMPLETE"));
            }
            // A structurally sound PASS set cannot substitute for independent
            // critical review, approved profiles and the actual release gate.
            return Err(Error("CLAIM_APPROVAL_NOT_IMPLEMENTED"));
        }
        reports.push(
            json!({"claim_id":id,"status":status,"evidence_verdicts":verdicts,
            "qualification_approved":false}),
        );
    }
    Ok(reports)
}
