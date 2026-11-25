//! Necessary prospective-governance joins, never approval or performance truth.
use crate::{
    evidence_io::{self, EvidenceRoot},
    evidence_schema,
};
use flow_model::{Error, identity, value::exact_fields};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    path::PathBuf,
    process::ExitCode,
};

// Historical identifiers only. Current numerical rules are defined below.
const OPERATOR_SHA256: &str = "8b17a2d76a14909bafbfb2f96dd2381a2fe388c02a31e046b5a11729a3555682";
const AMENDMENTS_SHA256: &str = "7434fb190912db37af0d86dc7bb5b299a1c8aa7d0b4b39825fa8a3e8fc587b88";
const CATALOG_SHA256: &str = "b9dd6359ffcf51c0a238a4a8436b3865e0da6498788a2e00f19f4ed6cb0db376";
pub(crate) const METRICS: &[(&str, &str, u64, u64, &str, &str)] = &[
    ("startup", "startup", 50, 25, "ms", "PB-01"),
    ("planning", "planning", 250, 100, "ms", "PB-02"),
    ("coordinator", "coordinator", 50, 32, "MiB", "PB-05"),
    ("handoff", "handoff", 16, 8, "MiB", "PB-14"),
    ("mapping", "mapping", 512, 256, "MiB", "PB-05"),
    (
        "distribution_native",
        "distribution",
        40,
        25,
        "MiB",
        "PB-01",
    ),
    ("distribution_web", "distribution", 80, 50, "MiB", "PB-01"),
];

fn hash(bytes: &[u8]) -> String {
    identity::blob_digest(bytes)[7..].to_owned()
}
fn fields(value: &Value, names: &[&str]) -> Result<(), Error> {
    exact_fields(
        value
            .as_object()
            .ok_or(Error("INVALID_PERFORMANCE_PROTOCOL"))?,
        names,
    )
    .map_err(|_| Error("INVALID_PERFORMANCE_PROTOCOL"))
}
fn text(value: &Value) -> Result<&str, Error> {
    value
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or(Error("INVALID_PERFORMANCE_PROTOCOL"))
}
fn digest(value: &Value) -> Result<&str, Error> {
    let value = text(value)?;
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Error("INVALID_PERFORMANCE_BINDING"));
    }
    Ok(value)
}
fn timestamp(value: &Value) -> Result<&str, Error> {
    let value = text(value)?;
    if value.len() != 20
        || value.as_bytes()[10] != b'T'
        || !value.ends_with('Z')
        || !evidence_schema::datetime(value)
    {
        return Err(Error("INVALID_PERFORMANCE_TIME"));
    }
    Ok(value)
}
pub(crate) fn raw(
    root: &EvidenceRoot,
    reference: &Value,
    remaining: &mut usize,
) -> Result<Vec<u8>, Error> {
    raw_limited(root, reference, remaining, evidence_io::RAW_CAP)
}
pub(crate) fn raw_limited(
    root: &EvidenceRoot,
    reference: &Value,
    remaining: &mut usize,
    maximum: usize,
) -> Result<Vec<u8>, Error> {
    fields(reference, &["path", "sha256", "size_bytes"])?;
    let size = reference["size_bytes"]
        .as_u64()
        .ok_or(Error("INVALID_PERFORMANCE_BINDING"))?;
    if size == 0 || size > maximum as u64 || size > *remaining as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let bytes = root.read(text(&reference["path"])?, maximum.min(*remaining))?;
    *remaining = remaining
        .checked_sub(bytes.len())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if bytes.len() as u64 != size || digest(&reference["sha256"])? != hash(&bytes) {
        return Err(Error("INVALID_PERFORMANCE_BINDING"));
    }
    Ok(bytes)
}
fn equal(left: &Value, right: &Value, code: &'static str) -> Result<(), Error> {
    if left == right {
        Ok(())
    } else {
        Err(Error(code))
    }
}
pub(crate) fn json_reference(
    root: &EvidenceRoot,
    reference: &Value,
    remaining: &mut usize,
) -> Result<Value, Error> {
    evidence_io::parse(&raw_limited(
        root,
        reference,
        remaining,
        evidence_io::JSON_CAP,
    )?)
}
fn expected_budgets() -> Value {
    METRICS.iter().map(|(metric,family,release,stretch,unit,_)|
        json!({"metric":metric,"family":family,"release":release,"stretch":stretch,"unit":unit})).collect()
}
fn reuse() -> Value {
    json!({"tasks":100,"legitimately_reusable_percent":80,"minimum_speedup":3,
        "baseline":"SAME_ENGINE_FORCED_FULL_RECOMPUTATION","contracts":"MATCHED_ISOLATION_DURABILITY_OUTPUTS_CHECKS"})
}
fn rules() -> Value {
    json!({"costs":["PREPARATION","QUALIFICATION","INSTALLATION","EXECUTION","PROCESS_TREE","HELPERS","LOGS",
        "ESSENTIAL_EVIDENCE","MAINTENANCE","SHUTDOWN","CLEANUP","OPERATOR_STEPS","NETWORK_PROVIDER_IF_SELECTED"],
        "product_failures":"RETAIN","slow_tails":"RETAIN","essential_evidence":"ALWAYS_ON",
        "optional_observer":"PAIRED_OFF_ON_RAW_OVERHEAD_NEVER_SUBTRACTED","ordering":"PAIRED_RANDOMIZED_BLOCKS",
        "stopping":"FIXED_COUNTS_NO_DATA_DEPENDENT_STOP","confidence":"PINNED_ANALYSIS_ONE_SIDED_FAMILYWISE_INTERVAL_OR_INCONCLUSIVE",
        "multiplicity":"BONFERRONI_EIGHT_PRIMARY_WORKLOADS_ALPHA_1_OVER_20",
        "worker_policy":"FRESH_WORKERS","durability_policy":"MATCHED_FULL_DURABILITY",
        "output_check_policy":"REQUIRED_VALIDATION_IN_BOTH_ARMS",
        "invalidity_causes":["OBSERVER_FAULT","MACHINE_BINDING_LOST","BROKEN_CLOCK_PROBE"],"pilot_policy":"DISJOINT_NEVER_RELABEL"})
}

pub fn entry(args: Vec<OsString>) -> ExitCode {
    if args.first().is_some_and(|arg| arg == "analysis-identity") {
        if args.len() != 1 {
            return usage();
        }
        println!("{}", crate::performance_analysis::manifest());
        return ExitCode::SUCCESS;
    }
    if args.first().is_some_and(|arg| arg == "analyze") {
        return crate::performance_analysis::entry(args.into_iter().skip(1).collect());
    }
    let mut args = args.into_iter();
    if args.next().as_deref() != Some(std::ffi::OsStr::new("check")) {
        return usage();
    }
    let (mut decision, mut root, mut campaign, mut expectation) = (None, None, None, None);
    let (mut draft, mut document) = (false, false);
    while let Some(flag) = args.next() {
        let slot = match flag.to_str() {
            Some("--decision") => &mut decision,
            Some("--evidence-root") => &mut root,
            Some("--campaign") => &mut campaign,
            Some("--expectation") => &mut expectation,
            Some("--draft") if !draft => {
                draft = true;
                continue;
            }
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
    let (Some(decision), Some(root)) = (decision, root) else {
        return usage();
    };
    if draft && (document || campaign.is_some() || expectation.is_some()) {
        return usage();
    }
    let result = (|| {
        let decision = evidence_io::read_json(&decision)?;
        let root = EvidenceRoot::open(&root)?;
        check(
            &decision,
            &root,
            campaign.as_deref(),
            expectation.as_deref(),
            draft,
            document,
        )
    })();
    let (mut report, code) = match result {
        Ok(report) => (report, 0),
        Err(error) => (
            json!({"joins_valid":false,"error":error.0}),
            if matches!(
                error.0,
                "PROTOCOL_APPROVAL_REQUIRED"
                    | "SELECTED_EXPECTATION_REQUIRED"
                    | "CONFIRMATION_MANIFEST_REQUIRED"
                    | "PROTOCOL_BINDINGS_UNRESOLVED"
            ) {
                4
            } else {
                1
            },
        ),
    };
    for key in [
        "performance_qualified",
        "confirmation_accepted",
        "b01_closed",
        "b02_closed",
        "approval_authenticity_proven",
    ] {
        report[key] = json!(false);
    }
    report["scope"] = json!(if draft {
        "DRAFT_STRUCTURE_ONLY"
    } else if document {
        "DOCUMENT_FIXTURE_ONLY"
    } else {
        "NECESSARY_PROSPECTIVE_JOINS_ONLY"
    });
    println!("{report}");
    ExitCode::from(code)
}
fn usage() -> ExitCode {
    eprintln!(
        "usage: xtask performance check --decision PATH --evidence-root PATH [--draft | --campaign PATH --expectation PATH [--document-fixture]]"
    );
    ExitCode::from(2)
}

fn check(
    decision: &Value,
    root: &EvidenceRoot,
    campaign_path: Option<&std::path::Path>,
    expectation_path: Option<&std::path::Path>,
    draft: bool,
    document: bool,
) -> Result<Value, Error> {
    fields(
        decision,
        &[
            "schema_version",
            "gate",
            "status",
            "synthetic",
            "direction_source",
            "baseline_operator_sha256",
            "amendment_register_sha256",
            "budgets",
            "reuse_comparison",
            "protocol",
            "approval",
        ],
    )?;
    if decision["schema_version"] != 1
        || decision["gate"] != "B01"
        || decision["synthetic"] != document
    {
        return Err(Error("SYNTHETIC_PERFORMANCE_QUALIFICATION"));
    }
    equal(
        &decision["budgets"],
        &expected_budgets(),
        "DIRECTION_VALUES_MISMATCH",
    )?;
    equal(
        &decision["reuse_comparison"],
        &reuse(),
        "DIRECTION_VALUES_MISMATCH",
    )?;
    if decision["baseline_operator_sha256"] != OPERATOR_SHA256
        || decision["amendment_register_sha256"] != AMENDMENTS_SHA256
    {
        return Err(Error("PERFORMANCE_AUTHORITY_MISMATCH"));
    }
    let mut remaining = evidence_io::TOTAL_CAP;
    raw(root, &decision["direction_source"], &mut remaining)?;
    let protocol = json_reference(root, &decision["protocol"], &mut remaining)?;
    fields(
        &protocol,
        &[
            "schema_version",
            "protocol_id",
            "synthetic",
            "author",
            "registered_at",
            "budget_scope",
            "catalog_sha256",
            "reference_machine",
            "target_profile",
            "analysis",
            "baseline",
            "random_seed",
            "workloads",
            "rules",
            "excluded_pilots",
            "selected_store",
            "features",
        ],
    )?;
    if protocol["schema_version"] != 2
        || protocol["synthetic"] != document
        || protocol["budget_scope"] != "DIRECTION_WORKLOADS_NOT_FULL_PB_CATALOG"
    {
        return Err(Error("INVALID_PERFORMANCE_PROTOCOL"));
    }
    text(&protocol["protocol_id"])?;
    text(&protocol["author"])?;
    let registered = timestamp(&protocol["registered_at"])?;
    if protocol["catalog_sha256"] != CATALOG_SHA256 {
        return Err(Error("PERFORMANCE_AUTHORITY_MISMATCH"));
    }
    equal(&protocol["rules"], &rules(), "INVALID_PERFORMANCE_RULES")?;
    if !["SQLITE_WAL", "SQLITE_ROLLBACK", "REDB_SNAPSHOT"]
        .contains(&text(&protocol["selected_store"])?)
    {
        return Err(Error("INVALID_PERFORMANCE_PROTOCOL"));
    }
    let features = protocol["features"]
        .as_array()
        .ok_or(Error("INVALID_PERFORMANCE_PROTOCOL"))?;
    let feature_names: BTreeSet<_> = features.iter().map(text).collect::<Result<_, _>>()?;
    if features.len() != feature_names.len()
        || ![
            "fresh_workers",
            "browser_capability_required",
            "prepared_offline_python_required",
        ]
        .iter()
        .all(|name| feature_names.contains(name))
    {
        return Err(Error("INVALID_PERFORMANCE_PROTOCOL"));
    }
    let mut unresolved = Vec::new();
    for field in ["reference_machine", "target_profile"] {
        if protocol[field].is_null() {
            unresolved.push(field.to_owned());
        } else {
            text(&protocol[field])?;
        }
    }
    for field in ["analysis", "baseline"] {
        if protocol[field].is_null() {
            unresolved.push(field.to_owned());
        } else {
            if field == "analysis" {
                crate::performance_analysis::validate_artifact(
                    root,
                    &protocol[field],
                    &mut remaining,
                )?;
            } else {
                raw(root, &protocol[field], &mut remaining)?;
            }
        }
    }
    if protocol["random_seed"].is_null() {
        unresolved.push("random_seed".to_owned());
    } else {
        digest(&protocol["random_seed"])?;
    }
    let pilots = protocol["excluded_pilots"]
        .as_array()
        .ok_or(Error("INVALID_PERFORMANCE_PROTOCOL"))?;
    if pilots.len() > 32 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut banned = BTreeSet::new();
    for pilot in pilots {
        raw(root, pilot, &mut remaining)?;
        if !banned.insert(text(&pilot["sha256"])?.to_owned()) {
            return Err(Error("INVALID_PERFORMANCE_PROTOCOL"));
        }
    }
    let cases = protocol["workloads"]
        .as_array()
        .ok_or(Error("INVALID_PERFORMANCE_PROTOCOL"))?;
    if cases.len() != 8 {
        return Err(Error("WORKLOAD_SET_MISMATCH"));
    }
    let mut workloads = BTreeMap::new();
    let mut expected_slots = 0_u64;
    for case in cases {
        fields(
            case,
            &[
                "metric",
                "benchmark_id",
                "fixture_identity",
                "practical_margin",
                "warmup_trials",
                "measured_trials",
                "estimator",
            ],
        )?;
        let id = text(&case["metric"])?;
        let (relation, value, unit, benchmark, estimator) = if id == "reuse_100_80" {
            (
                "AT_LEAST",
                3,
                "ratio",
                "PB-22",
                "PAIRED_LOG_SPEEDUP_WITH_PREREGISTERED_UNCERTAINTY",
            )
        } else {
            let (_, _, value, _, unit, benchmark) = METRICS
                .iter()
                .find(|row| row.0 == id)
                .ok_or(Error("WORKLOAD_SET_MISMATCH"))?;
            (
                "AT_MOST",
                *value,
                *unit,
                *benchmark,
                if id.starts_with("distribution_") {
                    "EXACT_COMPRESSED_BYTES"
                } else if *unit == "ms" {
                    "EMPIRICAL_P95_WITH_PREREGISTERED_UNCERTAINTY"
                } else {
                    "MAXIMUM_OBSERVED_PEAK"
                },
            )
        };
        equal(
            &case["practical_margin"],
            &json!({"relation":relation,"value":value,"unit":unit}),
            "MISSING_OR_CHANGED_PRACTICAL_MARGIN",
        )?;
        if case["benchmark_id"] != benchmark || case["estimator"] != estimator {
            return Err(Error("INVALID_PERFORMANCE_PROTOCOL"));
        }
        if case["fixture_identity"].is_null() {
            unresolved.push(format!("fixture:{id}"));
        } else {
            text(&case["fixture_identity"])?;
            if id == "reuse_100_80" {
                let expected = crate::performance_fixture::validate_artifact(root, &mut remaining)?;
                if case["fixture_identity"] != expected {
                    return Err(Error("STALE_PB22_FIXTURE_ARTIFACT"));
                }
            }
            if id == "startup" {
                let expected =
                    crate::performance_startup_fixture::validate_artifact(root, &mut remaining)?;
                if case["fixture_identity"] != expected {
                    return Err(Error("STALE_STARTUP_FIXTURE_ARTIFACT"));
                }
            }
            if id == "planning" {
                let expected =
                    crate::performance_planning_fixture::validate_artifact(root, &mut remaining)?;
                if case["fixture_identity"] != expected {
                    return Err(Error("STALE_PLANNING_FIXTURE_ARTIFACT"));
                }
            }
            if id == "coordinator" {
                let expected = crate::performance_coordinator_fixture::validate_artifact(
                    root,
                    &mut remaining,
                )?;
                if case["fixture_identity"] != expected {
                    return Err(Error("STALE_COORDINATOR_FIXTURE_ARTIFACT"));
                }
            }
            if id == "handoff" {
                let expected =
                    crate::performance_handoff_fixture::validate_artifact(root, &mut remaining)?;
                if case["fixture_identity"] != expected {
                    return Err(Error("STALE_HANDOFF_FIXTURE_ARTIFACT"));
                }
            }
            if id == "mapping" {
                let expected =
                    crate::performance_mapping_fixture::validate_artifact(root, &mut remaining)?;
                if case["fixture_identity"] != expected {
                    return Err(Error("STALE_MAPPING_FIXTURE_ARTIFACT"));
                }
            }
            if id == "distribution_native" || id == "distribution_web" {
                let expected = crate::performance_distribution_fixture::validate_artifact(
                    root,
                    &mut remaining,
                    id == "distribution_web",
                )?;
                if case["fixture_identity"] != expected {
                    return Err(Error("STALE_DISTRIBUTION_FIXTURE_ARTIFACT"));
                }
            }
        }
        let warm = case["warmup_trials"]
            .as_u64()
            .filter(|n| *n <= 100)
            .ok_or(Error("INVALID_PERFORMANCE_PROTOCOL"))?;
        let measured = case["measured_trials"]
            .as_u64()
            .filter(|n| *n > 0 && *n <= 1000)
            .ok_or(Error("INVALID_PERFORMANCE_PROTOCOL"))?;
        expected_slots = expected_slots
            .checked_add(warm + measured)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if expected_slots > 4096 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if workloads.insert(id, (warm, measured)).is_some() {
            return Err(Error("WORKLOAD_SET_MISMATCH"));
        }
    }
    if draft {
        if decision["status"] != "DRAFT_NOT_APPROVED" || !decision["approval"].is_null() {
            return Err(Error("INVALID_PERFORMANCE_PROTOCOL"));
        }
        return Ok(
            json!({"joins_valid":true,"approval_state":"NOT_APPROVED","unresolved_bindings":unresolved,
            "direction_families":6,"budget_rows":7,"workloads":8,"protocol_sha256":decision["protocol"]["sha256"]}),
        );
    }
    if decision["approval"].is_null() {
        return Err(Error("PROTOCOL_APPROVAL_REQUIRED"));
    }
    if decision["status"] != "APPROVAL_DECLARED" {
        return Err(Error("INVALID_PERFORMANCE_PROTOCOL"));
    }
    if !unresolved.is_empty() {
        return Err(Error("PROTOCOL_BINDINGS_UNRESOLVED"));
    }
    let context =
        evidence_io::read_json(expectation_path.ok_or(Error("SELECTED_EXPECTATION_REQUIRED"))?)?;
    fields(
        &context,
        &[
            "schema_version",
            "synthetic",
            "protocol_sha256",
            "approval_sha256",
            "direction_sha256",
            "campaign_id",
            "source_sha256",
            "build_identity",
            "reference_machine",
            "target_profile",
            "selected_store",
            "features",
        ],
    )?;
    if context["schema_version"] != 2 || context["synthetic"] != document {
        return Err(Error("SYNTHETIC_PERFORMANCE_QUALIFICATION"));
    }
    for field in [
        "protocol_sha256",
        "approval_sha256",
        "direction_sha256",
        "source_sha256",
    ] {
        digest(&context[field])?;
    }
    for field in [
        "campaign_id",
        "build_identity",
        "reference_machine",
        "target_profile",
    ] {
        text(&context[field])?;
    }
    if !["SQLITE_WAL", "SQLITE_ROLLBACK", "REDB_SNAPSHOT"]
        .contains(&text(&context["selected_store"])?)
    {
        return Err(Error("INVALID_PERFORMANCE_BINDING"));
    }
    for (selected, actual) in [
        ("protocol_sha256", &decision["protocol"]["sha256"]),
        ("approval_sha256", &decision["approval"]["sha256"]),
        ("direction_sha256", &decision["direction_source"]["sha256"]),
        ("reference_machine", &protocol["reference_machine"]),
        ("target_profile", &protocol["target_profile"]),
        ("selected_store", &protocol["selected_store"]),
        ("features", &protocol["features"]),
    ] {
        equal(
            &context[selected],
            actual,
            "SELECTED_PERFORMANCE_BINDING_MISMATCH",
        )?;
    }
    let approval = json_reference(root, &decision["approval"], &mut remaining)?;
    fields(
        &approval,
        &[
            "schema_version",
            "synthetic",
            "kind",
            "scope",
            "protocol_sha256",
            "direction_sha256",
            "approved_by",
            "approved_at",
        ],
    )?;
    if approval["schema_version"] != 1
        || approval["synthetic"] != document
        || approval["kind"] != "PROSPECTIVE_PROTOCOL_APPROVAL"
        || approval["scope"] != "B01_ONLY_NOT_B02"
    {
        return Err(Error("INVALID_PERFORMANCE_APPROVAL"));
    }
    text(&approval["approved_by"])?;
    for field in ["protocol_sha256", "direction_sha256"] {
        equal(
            &approval[field],
            &context[field],
            "APPROVAL_BINDING_MISMATCH",
        )?;
    }
    let approved = timestamp(&approval["approved_at"])?;
    if registered > approved {
        return Err(Error("APPROVAL_PRECEDES_REGISTRATION"));
    }
    let campaign =
        evidence_io::read_json(campaign_path.ok_or(Error("CONFIRMATION_MANIFEST_REQUIRED"))?)?;
    fields(
        &campaign,
        &[
            "schema_version",
            "synthetic",
            "purpose",
            "campaign_id",
            "protocol_sha256",
            "source_sha256",
            "build_identity",
            "reference_machine",
            "target_profile",
            "selected_store",
            "sampling_started_at",
            "features",
            "planned_workloads",
            "samples",
        ],
    )?;
    if campaign["schema_version"] != 2
        || campaign["synthetic"] != document
        || campaign["purpose"] != "CONFIRMATION"
    {
        return Err(Error("PILOT_CANNOT_BECOME_CONFIRMATION"));
    }
    for field in [
        "campaign_id",
        "protocol_sha256",
        "source_sha256",
        "build_identity",
        "reference_machine",
        "target_profile",
        "selected_store",
        "features",
    ] {
        equal(
            &campaign[field],
            &context[field],
            "SELECTED_CAMPAIGN_MISMATCH",
        )?;
    }
    let started = timestamp(&campaign["sampling_started_at"])?;
    if approved >= started {
        return Err(Error("APPROVAL_NOT_PROSPECTIVE"));
    }
    let planned = campaign["planned_workloads"]
        .as_array()
        .ok_or(Error("WORKLOAD_SET_MISMATCH"))?;
    let planned_ids: BTreeSet<_> = planned.iter().map(text).collect::<Result<_, _>>()?;
    if planned.len() != workloads.len() || planned_ids != workloads.keys().copied().collect() {
        return Err(Error("WORKLOAD_SET_MISMATCH"));
    }
    let samples = campaign["samples"]
        .as_array()
        .ok_or(Error("INCOMPLETE_SAMPLE_LEDGER"))?;
    if samples.len() as u64 != expected_slots {
        return Err(Error("INCOMPLETE_SAMPLE_LEDGER"));
    }
    let mut seen = BTreeSet::new();
    let mut outcomes = BTreeMap::new();
    let mut first = None;
    for sample in samples {
        fields(
            sample,
            &[
                "workload",
                "phase",
                "ordinal",
                "executed_at",
                "outcome",
                "invalidity_reason",
                "raw",
            ],
        )?;
        let id = text(&sample["workload"])?;
        let phase = text(&sample["phase"])?;
        let (warm, measured) = workloads.get(id).ok_or(Error("WORKLOAD_SET_MISMATCH"))?;
        let bound = match phase {
            "WARMUP" => *warm,
            "MEASUREMENT" => *measured,
            _ => return Err(Error("PILOT_CANNOT_BECOME_CONFIRMATION")),
        };
        let ordinal = sample["ordinal"]
            .as_u64()
            .filter(|n| *n < bound)
            .ok_or(Error("INVALID_SAMPLE_SLOT"))?;
        if !seen.insert((id, phase, ordinal)) {
            return Err(Error("DUPLICATE_SAMPLE_SLOT"));
        }
        let executed = timestamp(&sample["executed_at"])?;
        if approved >= executed {
            return Err(Error("APPROVAL_NOT_PROSPECTIVE"));
        }
        first = Some(first.map_or(executed, |previous: &str| previous.min(executed)));
        let outcome = text(&sample["outcome"])?;
        if ![
            "SUCCEEDED",
            "FAILED",
            "TIMED_OUT",
            "RESOURCE_LIMIT",
            "HARNESS_INVALID",
        ]
        .contains(&outcome)
        {
            return Err(Error("INVALID_SAMPLE_OUTCOME"));
        }
        if outcome == "HARNESS_INVALID" {
            if ![
                "OBSERVER_FAULT",
                "MACHINE_BINDING_LOST",
                "BROKEN_CLOCK_PROBE",
            ]
            .contains(&text(&sample["invalidity_reason"])?)
            {
                return Err(Error("INVALID_HARNESS_EXCLUSION"));
            }
        } else if !sample["invalidity_reason"].is_null() {
            return Err(Error("INVALID_HARNESS_EXCLUSION"));
        }
        if banned.contains(text(&sample["raw"]["sha256"])?) {
            return Err(Error("PILOT_CANNOT_BECOME_CONFIRMATION"));
        }
        raw(root, &sample["raw"], &mut remaining)?;
        *outcomes.entry(outcome).or_insert(0_u64) += 1;
    }
    if first != Some(started) {
        return Err(Error("CAMPAIGN_TIME_MISMATCH"));
    }
    Ok(
        json!({"joins_valid":true,"protocol_sha256":decision["protocol"]["sha256"],"declared_outcomes":outcomes,
        "sample_slots_retained":seen.len(),"workloads":workloads.len(),"error":null}),
    )
}
