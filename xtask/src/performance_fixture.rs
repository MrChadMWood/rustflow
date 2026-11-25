//! Fixed PB-22 definition/reference oracle. No native reuse or execution authority.
use crate::{
    evidence_io::{self, EvidenceRoot},
    performance,
};
use flow_model::{Error, Limits, identity, value::exact_fields};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    path::PathBuf,
    process::ExitCode,
};
pub const ARTIFACT: &str = "benchmarks/fixtures/pb22-v8.json";

fn sha(bytes: &[u8]) -> String {
    identity::blob_digest(bytes)[7..].to_owned()
}
fn canonical(value: &Value) -> Result<Vec<u8>, Error> {
    identity::canonical(
        value,
        Limits {
            bytes: evidence_io::JSON_CAP,
            depth: 32,
            nodes: 131072,
            integer_digits: 20,
        },
    )
}
fn fields(value: &Value, names: &[&str]) -> Result<(), Error> {
    exact_fields(value.as_object().ok_or(Error("INVALID_PB22_CASE"))?, names)
        .map_err(|_| Error("INVALID_PB22_CASE"))
}
fn text(value: &Value) -> Result<&str, Error> {
    value.as_str().ok_or(Error("INVALID_PB22_CASE"))
}
fn digest(value: &Value) -> Result<&str, Error> {
    let value = text(value)?;
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Error("INVALID_PB22_DIGEST"));
    }
    Ok(value)
}
pub fn payload(ordinal: usize, generation: u8) -> Vec<u8> {
    let label = format!("rustflow-pb22-v1/unit_{ordinal:03}/generation_{generation}|");
    label
        .as_bytes()
        .iter()
        .copied()
        .cycle()
        .take(4096)
        .collect()
}
fn result(ordinal: usize, generation: u8) -> String {
    let mut bytes = payload(ordinal, generation);
    bytes.extend_from_slice(&[b'0'; 64]);
    let mut state = String::new();
    for _ in 0..(ordinal % 4 + 1) {
        state = sha(&bytes);
        bytes[4096..].copy_from_slice(state.as_bytes());
    }
    state
}
fn kernel_sha() -> String {
    sha(include_bytes!(
        "../../tests/fixtures/performance/pb22_worker.py"
    ))
}
pub fn manifest() -> Value {
    let units: Vec<_>=(0..100).map(|ordinal| {
        let generation=if ordinal<80{1}else{2};
        json!({"ordinal":ordinal,"task_path":format!("unit_{ordinal:03}"),"hash_rounds":ordinal%4+1,
            "baseline_input_sha256":sha(&payload(ordinal,1)),"current_input_sha256":sha(&payload(ordinal,generation)),
            "baseline_output_hex":result(ordinal,1),"current_output_hex":result(ordinal,generation)})
    }).collect();
    let files: &[(&str, &[u8])] = &[
        (
            "xtask/src/performance_fixture.rs",
            include_bytes!("performance_fixture.rs"),
        ),
        (
            "tests/fixtures/performance/pb22_worker.py",
            include_bytes!("../../tests/fixtures/performance/pb22_worker.py"),
        ),
        (
            "benchmarks/fixtures/pb22-v1.md",
            include_bytes!("../../benchmarks/fixtures/pb22-v1.md"),
        ),
        ("xtask/src/evidence_io.rs", include_bytes!("evidence_io.rs")),
        ("xtask/src/performance.rs", include_bytes!("performance.rs")),
    ];
    let sources: Vec<_> = files
        .iter()
        .map(|(path, bytes)| json!({"path":path,"sha256":sha(bytes),"size_bytes":bytes.len()}))
        .collect();
    let mut value = json!({"schema_version":1,"fixture_kind":"PB22_REFERENCE_DEFINITION_NOT_NATIVE_REUSE","artifact_path":ARTIFACT,
        "definition":{"task_count":100,"edges":[],"payload_bytes":4096,"bytes_hashed_per_round":4160,
            "total_hash_rounds":250,"eligible_hash_rounds":200,"expected_reusable_units":80,
            "kernel_source_sha256":kernel_sha(),"cost_unit":"DECLARED_HASH_ROUND_NOT_MEASURED_CPU","units":units},"source_files":sources});
    value["fixture_identity"] = json!(format!(
        "fixture:sha256:{}",
        sha(&canonical(&value).expect("fixed bounded fixture definition"))
    ));
    value
}
pub(crate) fn validate_artifact(
    root: &EvidenceRoot,
    remaining: &mut usize,
) -> Result<String, Error> {
    let bytes = root.read(ARTIFACT, evidence_io::JSON_CAP.min(*remaining))?;
    *remaining = remaining
        .checked_sub(bytes.len())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let data = evidence_io::parse(&bytes)?;
    if data != manifest() {
        return Err(Error("STALE_PB22_FIXTURE_ARTIFACT"));
    }
    for file in data["source_files"]
        .as_array()
        .ok_or(Error("STALE_PB22_FIXTURE_ARTIFACT"))?
    {
        performance::raw(root, file, remaining)?;
    }
    Ok(text(&data["fixture_identity"])?.to_owned())
}

pub fn entry(args: Vec<OsString>) -> ExitCode {
    let mut args = args.into_iter();
    let Some(operation) = args.next() else {
        return usage();
    };
    if operation == "planning-identity" {
        if args.next().is_some() {
            return usage();
        }
        println!("{}", crate::performance_planning_fixture::manifest());
        return ExitCode::SUCCESS;
    }
    if operation == "coordinator-identity" {
        if args.next().is_some() {
            return ExitCode::from(2);
        }
        println!("{}", crate::performance_coordinator_fixture::manifest());
        return ExitCode::SUCCESS;
    }
    if operation == "handoff-identity" {
        if args.next().is_some() {
            return ExitCode::from(2);
        }
        println!("{}", crate::performance_handoff_fixture::manifest());
        return ExitCode::SUCCESS;
    }
    if operation == "mapping-identity" {
        if args.next().is_some() {
            return ExitCode::from(2);
        }
        println!("{}", crate::performance_mapping_fixture::manifest());
        return ExitCode::SUCCESS;
    }
    if operation == "distribution-native-identity" || operation == "distribution-web-identity" {
        if args.next().is_some() {
            return ExitCode::from(2);
        }
        println!(
            "{}",
            crate::performance_distribution_fixture::manifest(
                operation == "distribution-web-identity"
            )
        );
        return ExitCode::SUCCESS;
    }
    if operation == "planning-check" {
        return crate::performance_planning_fixture::entry(args.collect());
    }
    if operation == "startup-identity" {
        if args.next().is_some() {
            return usage();
        }
        println!("{}", crate::performance_startup_fixture::manifest());
        return ExitCode::SUCCESS;
    }
    if operation == "identity" {
        if args.next().is_some() {
            return usage();
        }
        println!("{}", manifest());
        return ExitCode::SUCCESS;
    }
    if operation != "check" {
        return usage();
    }
    let (mut input, mut root, mut document) = (None, None, false);
    while let Some(flag) = args.next() {
        let slot = match flag.to_str() {
            Some("--input") => &mut input,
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
    let (Some(input), Some(root)) = (input, root) else {
        return usage();
    };
    let result = (|| {
        let bytes = evidence_io::read_bytes(&input, evidence_io::JSON_CAP)?;
        let mut remaining = evidence_io::TOTAL_CAP
            .checked_sub(bytes.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut result = check(
            &evidence_io::parse(&bytes)?,
            &EvidenceRoot::open(&root)?,
            &mut remaining,
            document,
        )?;
        result["input_sha256"] = json!(sha(&bytes));
        Ok::<_, Error>(result)
    })();
    let (mut report, code) = match result {
        Ok(report) => (report, 0),
        Err(error) => (json!({"error":error.0}), 1),
    };
    report["scope"] = json!("REFERENCE_FIXTURE_ORACLE_ONLY");
    for field in [
        "native_reuse_qualified",
        "performance_qualified",
        "execution_authorized",
        "b01_closed",
        "b02_closed",
    ] {
        report[field] = json!(false);
    }
    println!("{report}");
    ExitCode::from(code)
}
fn usage() -> ExitCode {
    eprintln!(
        "usage: xtask performance-fixture identity | check --input PATH --evidence-root PATH --document-fixture"
    );
    ExitCode::from(2)
}

fn decision(
    current: &Value,
    cache: &Value,
    input_digest: &str,
    ordinal: usize,
    selected: &Value,
    root: &EvidenceRoot,
    remaining: &mut usize,
) -> Result<(&'static str, &'static str), Error> {
    if cache.is_null() {
        return Ok(("WOULD_EXECUTE", "NO_BASELINE_RECORD"));
    }
    fields(
        cache,
        &[
            "baseline",
            "implementation",
            "input_digest",
            "environment",
            "context",
            "policy",
            "codec",
            "execution_status",
            "acceptance_status",
            "effect_state",
            "output",
            "check",
        ],
    )?;
    for key in [
        "baseline",
        "implementation",
        "input_digest",
        "environment",
        "context",
        "policy",
    ] {
        digest(&cache[key])?;
    }
    let output = &cache["output"];
    fields(output, &["path", "sha256", "size_bytes"])?;
    digest(&output["sha256"])?;
    if output["size_bytes"] != 64 || cache["codec"] != "ASCII_SHA256_HEX_V1" {
        return Err(Error("INVALID_PB22_CASE"));
    }
    let check = &cache["check"];
    fields(check, &["validator", "configuration", "subject", "status"])?;
    for key in ["validator", "configuration", "subject"] {
        digest(&check[key])?;
    }
    if !["PURE_LOCAL", "UNCERTAIN_EFFECT"].contains(&text(&cache["effect_state"])?)
        || !["SUCCEEDED", "FAILED", "UNKNOWN"].contains(&text(&cache["execution_status"])?)
        || !["ACCEPTED", "NOT_ACCEPTED"].contains(&text(&cache["acceptance_status"])?)
        || !["PASS", "FAIL", "NOT_RUN"].contains(&text(&check["status"])?)
    {
        return Err(Error("INVALID_PB22_CASE"));
    }
    if cache["effect_state"] == "UNCERTAIN_EFFECT" {
        return Ok(("WOULD_BLOCK", "UNRECONCILED_EFFECT"));
    }
    if cache["baseline"] != *selected {
        return Ok(("WOULD_BLOCK", "STALE_SELECTED_BASELINE"));
    }
    if current["dependency_mode"] == "OPAQUE_NONCACHEABLE" {
        return Ok(("WOULD_EXECUTE", "OPAQUE_DEPENDENCIES"));
    }
    if cache["execution_status"] != "SUCCEEDED" || cache["acceptance_status"] != "ACCEPTED" {
        return Ok(("WOULD_EXECUTE", "BASELINE_NOT_ACCEPTED"));
    }
    if cache["implementation"] != kernel_sha() || current["implementation"] != kernel_sha() {
        return Ok(("WOULD_EXECUTE", "IMPLEMENTATION_CHANGED"));
    }
    if cache["input_digest"] != sha(&payload(ordinal, 1)) {
        return Ok(("WOULD_EXECUTE", "BASELINE_INPUT_BINDING_CHANGED"));
    }
    if cache["input_digest"] != input_digest
        || ["environment", "context", "policy"]
            .iter()
            .any(|field| cache[field] != current[field])
    {
        return Ok(("WOULD_EXECUTE", "COMPUTATION_CONTEXT_CHANGED"));
    }
    if *remaining < 64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let bytes = match root.read_optional(text(&output["path"])?, 64) {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return Ok(("WOULD_EXECUTE", "OUTPUT_UNAVAILABLE")),
        Err(Error("RESOURCE_LIMIT")) => return Ok(("WOULD_EXECUTE", "OUTPUT_INTEGRITY_MISMATCH")),
        Err(error) => return Err(error),
    };
    *remaining = remaining
        .checked_sub(bytes.len())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if bytes.len() != 64 || output["sha256"] != sha(&bytes) {
        return Ok(("WOULD_EXECUTE", "OUTPUT_INTEGRITY_MISMATCH"));
    }
    if bytes != result(ordinal, if ordinal < 80 { 1 } else { 2 }).as_bytes() {
        return Ok(("WOULD_EXECUTE", "REFERENCE_RESULT_MISMATCH"));
    }
    if check["validator"] != current["validator"]
        || check["configuration"] != current["check_configuration"]
        || check["subject"] != output["sha256"]
    {
        return Ok(("WOULD_VALIDATE", "CHECK_BINDING_CHANGED"));
    }
    Ok(match text(&check["status"])? {
        "PASS" => ("WOULD_REUSE", "MATCHED_RETAINED_OUTPUT_AND_CHECK"),
        "FAIL" => ("WOULD_BLOCK", "REQUIRED_CHECK_FAILED"),
        _ => ("WOULD_VALIDATE", "CHECK_NOT_RUN"),
    })
}
fn check(
    input: &Value,
    root: &EvidenceRoot,
    remaining: &mut usize,
    document: bool,
) -> Result<Value, Error> {
    fields(
        input,
        &[
            "schema_version",
            "purpose",
            "synthetic",
            "fixture_identity",
            "selected_baseline",
            "current",
            "units",
        ],
    )?;
    if !document
        || input["schema_version"] != 1
        || input["purpose"] != "REFERENCE_FIXTURE"
        || input["synthetic"] != true
    {
        return Err(Error("REFERENCE_FIXTURE_NOT_NATIVE_REUSE"));
    }
    let fixture = manifest();
    if input["fixture_identity"] != fixture["fixture_identity"] {
        return Err(Error("STALE_PB22_FIXTURE_ARTIFACT"));
    }
    digest(&input["selected_baseline"])?;
    let current = &input["current"];
    fields(
        current,
        &[
            "implementation",
            "environment",
            "context",
            "policy",
            "validator",
            "check_configuration",
            "dependency_mode",
        ],
    )?;
    for field in [
        "implementation",
        "environment",
        "context",
        "policy",
        "validator",
        "check_configuration",
    ] {
        digest(&current[field])?;
    }
    if !["DECLARED", "OPAQUE_NONCACHEABLE"].contains(&text(&current["dependency_mode"])?) {
        return Err(Error("INVALID_PB22_CASE"));
    }
    let units = input["units"]
        .as_array()
        .filter(|rows| rows.len() == 100)
        .ok_or(Error("PB22_CARDINALITY_MISMATCH"))?;
    let mut seen = BTreeSet::new();
    let mut results = Vec::new();
    let mut counts = BTreeMap::new();
    let mut reusable = 0_u64;
    let mut total = 0_u64;
    for unit in units {
        fields(unit, &["ordinal", "current_input", "cache"])?;
        let ordinal = unit["ordinal"]
            .as_u64()
            .filter(|n| *n < 100)
            .ok_or(Error("PB22_CARDINALITY_MISMATCH"))?;
        if !seen.insert(ordinal) {
            return Err(Error("PB22_CARDINALITY_MISMATCH"));
        }
        if unit["current_input"]["size_bytes"] != 4096 {
            return Err(Error("INVALID_PB22_CASE"));
        }
        let bytes = performance::raw_limited(root, &unit["current_input"], remaining, 4096)?;
        let index = usize::try_from(ordinal).map_err(|_| Error("RESOURCE_LIMIT"))?;
        let generation = if ordinal < 80 { 1 } else { 2 };
        if bytes != payload(index, generation) {
            return Err(Error("PB22_FIXTURE_INPUT_MUTATED"));
        }
        let (action, reason) = decision(
            current,
            &unit["cache"],
            &sha(&bytes),
            index,
            &input["selected_baseline"],
            root,
            remaining,
        )?;
        let rounds = ordinal % 4 + 1;
        total += rounds;
        if action == "WOULD_REUSE" {
            reusable += rounds;
        }
        *counts.entry(action).or_insert(0_u64) += 1;
        results
            .push(json!({"ordinal":ordinal,"action":action,"reason":reason,"hash_rounds":rounds}));
    }
    results.sort_by_key(|row| row["ordinal"].as_u64());
    Ok(
        json!({"fixture_identity":fixture["fixture_identity"],"unit_count":seen.len(),"actions":counts,"unit_results":results,
        "total_hash_rounds":total,"eligible_reuse_hash_rounds":reusable,"total_declared_hash_bytes":total*4160,
        "eligible_reuse_declared_hash_bytes":reusable*4160,"final_output_equivalence":"REFERENCE_ORACLE_REQUIRED_NOT_NATIVE_EXECUTION_PROOF",
        "runtime_costs_and_speedup":"NOT_MEASURED","baseline_metadata_authenticity":"NOT_PROVEN"}),
    )
}
