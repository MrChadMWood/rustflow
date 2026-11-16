//! Conservative or explicitly declared candidate coverage, never a release gate.
use crate::{
    evidence, evidence_applicability,
    evidence_io::{self, EvidenceRoot, read_budgeted_json as read},
    evidence_schema,
    evidence_selection::{self, FIELDS as SELECTION},
};
use flow_model::{Error, identity, value::exact_fields};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    path::PathBuf,
    process::ExitCode,
};

pub fn entry(args: Vec<OsString>) -> ExitCode {
    let mut args = args.into_iter();
    let (mut index, mut root, mut document) = (None, None, false);
    while let Some(flag) = args.next() {
        let slot = match flag.to_str() {
            Some("--index") => &mut index,
            Some("--evidence-root") => &mut root,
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
    let (Some(index), Some(root)) = (index, root) else {
        return usage();
    };
    let result = (|| {
        let index = evidence_io::read_json(&index)?;
        inventory(&index, &EvidenceRoot::open(&root)?, document)
    })();
    let (report, passed) = match result {
        Ok(report) => {
            let passed = report["coverage_complete"] == true;
            (report, passed)
        }
        Err(error) => (
            json!({"error":error.0,"coverage_complete":false,
            "product_qualification_proven":false,"release_accepted":false}),
            false,
        ),
    };
    println!("{report}");
    ExitCode::from(if passed { 0 } else { 1 })
}

fn usage() -> ExitCode {
    eprintln!(
        "usage: xtask evidence coverage --index PATH --evidence-root PATH [--document-fixture]"
    );
    ExitCode::from(2)
}

fn fields(value: &Value, names: &[&str]) -> Result<(), Error> {
    exact_fields(value.as_object().ok_or(Error("INVALID_COVERAGE"))?, names)
        .map_err(|_| Error("INVALID_COVERAGE"))
}

fn inventory(index: &Value, root: &EvidenceRoot, document: bool) -> Result<Value, Error> {
    let selected = index["scope"] == "SELECTED_ACTIVE_MANDATORY";
    if selected {
        fields(
            index,
            &[
                "schema_version",
                "scope",
                "selection",
                "receipts",
                "applicability",
            ],
        )?;
    } else {
        fields(index, &["schema_version", "scope", "selection", "receipts"])?;
    }
    if (selected && index["schema_version"] != 2)
        || (!selected && (index["schema_version"] != 1 || index["scope"] != "ALL_ACTIVE_MANDATORY"))
    {
        return Err(Error("INVALID_COVERAGE"));
    }
    let selection = &index["selection"];
    evidence_selection::validate(selection).map_err(|_| Error("INVALID_COVERAGE"))?;
    let entries = index["receipts"]
        .as_array()
        .ok_or(Error("INVALID_COVERAGE"))?;
    if entries.len() > 512 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut remaining = evidence_io::TOTAL_CAP;
    let provenance = if selected {
        evidence_applicability::declaration(index, root, &mut remaining)?
    } else {
        Value::Null
    };
    let rows: Value =
        serde_json::from_str(evidence::REGISTRY).map_err(|_| Error("INVALID_AUTHORITY"))?;
    let mut all_ids = BTreeSet::new();
    let mut required = BTreeMap::new();
    let mut excluded = Vec::new();
    let mut excluded_ids = BTreeSet::new();
    for row in rows.as_array().ok_or(Error("INVALID_AUTHORITY"))? {
        let id = row["requirement_id"]
            .as_str()
            .ok_or(Error("INVALID_AUTHORITY"))?;
        if !all_ids.insert(id) {
            return Err(Error("INVALID_AUTHORITY"));
        }
        if row["priority"] == "MANDATORY" {
            let (active, condition) = evidence_applicability::active(row, selection)?;
            if selected && !active {
                excluded_ids.insert(id);
                excluded.push(json!({"requirement_id":id,"verification_case":row["verification_case"],
                    "source_scope":row["scope"],"condition":condition,"disposition":"EXCLUDED_BY_DECLARED_SELECTION"}));
                continue;
            }
            required.insert(
                id,
                row["verification_case"]
                    .as_str()
                    .ok_or(Error("INVALID_AUTHORITY"))?,
            );
        }
    }
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    let mut valid = BTreeSet::new();
    let mut invalid = Vec::new();
    let mut non_pass = Vec::new();
    for entry in entries {
        fields(entry, &["record", "expectation"])?;
        let result = (|| {
            let record = read(root, &entry["record"], &mut remaining)?;
            let id = record["requirement_id"]
                .as_str()
                .ok_or(Error("INVALID_EVIDENCE"))?;
            *seen.entry(id.to_owned()).or_default() += 1;
            if excluded_ids.contains(id) {
                return Err(Error("INACTIVE_REQUIREMENT"));
            }
            let context = read(root, &entry["expectation"], &mut remaining)?;
            if SELECTION.iter().any(|key| context[key] != selection[key]) {
                return Err(Error("COVERAGE_SELECTION_MISMATCH"));
            }
            evidence::check_with_budget(&record, &context, root, document, &mut remaining)?;
            valid.insert(id.to_owned());
            if record["verdict"] != "PASS" {
                non_pass.push(
                    json!({"requirement_id":id,"verification_case":record["verification_case"],
                    "verdict":record["verdict"]}),
                );
            }
            Ok::<(), Error>(())
        })();
        if let Err(error) = result {
            invalid.push(json!({"record":entry["record"],"error":error.0}));
        }
    }
    let missing: Vec<_> = required
        .iter()
        .filter(|(id, _)| !valid.contains(**id))
        .map(|(id, case)| json!({"requirement_id":id,"verification_case":case}))
        .collect();
    let duplicates: Vec<_> = seen
        .iter()
        .filter(|(_, count)| **count > 1)
        .map(|(id, count)| json!({"requirement_id":id,"count":count}))
        .collect();
    Ok(
        json!({"scope":index["scope"],"mode":if document {"DOCUMENT_FIXTURE_ONLY"} else {"NECESSARY_EVIDENCE_JOINS_ONLY"},
        "required_count":required.len(),"validated_count":valid.len(),"missing":missing,
        "duplicates":duplicates,"invalid":invalid,"non_pass":non_pass,
        "coverage_complete":missing.is_empty() && duplicates.is_empty() && invalid.is_empty() && non_pass.is_empty(),
        "conditional_exclusions_supported":selected,"excluded":excluded,"applicability_provenance":provenance,
        "selection_approval_proven":false,"product_qualification_proven":false,"release_accepted":false,
        "registry_sha256":&identity::blob_digest(evidence::REGISTRY.as_bytes())[7..],
        "schema_sha256":evidence_schema::schema_sha256()}),
    )
}
