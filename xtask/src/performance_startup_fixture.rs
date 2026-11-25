//! Exact startup budget-component definition, not full PB-01 or warm acceptance.
use crate::{
    evidence_io::{self, EvidenceRoot},
    performance,
};
use flow_model::{Error, Limits, identity};
use serde_json::{Value, json};

pub const ARTIFACT: &str = "benchmarks/fixtures/startup-v15.json";
pub fn manifest() -> Value {
    let files: &[(&str, &[u8])] = &[
        (
            "xtask/src/performance_startup_fixture.rs",
            include_bytes!("performance_startup_fixture.rs"),
        ),
        (
            "benchmarks/fixtures/startup-v1.md",
            include_bytes!("../../benchmarks/fixtures/startup-v1.md"),
        ),
        (
            "benchmarks/startup/warm_cache.py",
            include_bytes!("../../benchmarks/startup/warm_cache.py"),
        ),
        (
            "benchmarks/startup/linux_trace.py",
            include_bytes!("../../benchmarks/startup/linux_trace.py"),
        ),
        (
            "benchmarks/startup/measure.py",
            include_bytes!("../../benchmarks/startup/measure.py"),
        ),
        (
            "benchmarks/startup/blocks.py",
            include_bytes!("../../benchmarks/startup/blocks.py"),
        ),
        (
            "crates/flow-cli/src/bootstrap.rs",
            include_bytes!("../../crates/flow-cli/src/bootstrap.rs"),
        ),
        (
            "crates/flow-cli/src/main.rs",
            include_bytes!("../../crates/flow-cli/src/main.rs"),
        ),
        (
            "crates/flow-cli/src/commands/mod.rs",
            include_bytes!("../../crates/flow-cli/src/commands/mod.rs"),
        ),
        (
            "crates/flow-runtime/src/metrics.rs",
            include_bytes!("../../crates/flow-runtime/src/metrics.rs"),
        ),
        ("xtask/src/evidence_io.rs", include_bytes!("evidence_io.rs")),
    ];
    let sources: Vec<_>=files.iter().map(|(path,bytes)|json!({"path":path,"sha256":&identity::blob_digest(bytes)[7..],"size_bytes":bytes.len()})).collect();
    let mut data = json!({"schema_version":1,"fixture_kind":"STARTUP_BUDGET_COMPONENT_NOT_FULL_PB01","artifact_path":ARTIFACT,
        "definition":{"primary_commands":[["--help"],["--version"]],"primary_format":"HUMAN_UNINSTRUMENTED",
            "measured_unit":"PREREGISTERED_RANDOM_ORDER_TWO_FRESH_PROCESS_BLOCK",
            "primary_value":"MAXIMUM_PRIMARY_LAUNCH_TO_REAP_NS_PER_BLOCK",
            "quantity_scope":"PARENT_LAUNCH_TO_REAP_WALL_NS","essential_output":"ALWAYS_REQUIRED",
            "diagnostics":"ALIASES_JSON_AND_OPTIONAL_OBSERVATION_NEVER_POOLED_PRIMARY",
            "required_cleanup":["WAIT4_REAP","PIDFD_DEATH","OUTPUT_EOF","RECORDED_OWNED_SCRATCH"],
            "cache_file_set":"EXECUTABLE_PT_INTERP_SUCCESSFUL_TRACE_SELECTED_REGULAR_FILES",
            "cache_probe":"BOUNDED_READ_SHA256_OWNER_VISIBLE_MINCORE_SNAPSHOTS",
            "cache_visibility_unknown":"UNVERIFIABLE_NEVER_WARM_ACCEPTANCE",
            "cache_faults_and_slow_tails":"RETAIN_NO_RETROACTIVE_EXCLUSION",
            "cold_regime":"SEPARATE_REAL_CAPABILITY_REQUIRED_NO_GLOBAL_EVICTION",
            "full_pb01_prerequisites":["LF-T003","LF-T008","LF-T042"],
            "implementation_scope":"BOUNDED_SEEDED_EXPLORATORY_PRIMARY_BLOCKS_NOT_CONFIRMATION_DRIVER"},"source_files":sources});
    let bytes = identity::canonical(
        &data,
        Limits {
            bytes: evidence_io::JSON_CAP,
            depth: 32,
            nodes: 131072,
            integer_digits: 20,
        },
    )
    .expect("fixed bounded startup definition");
    data["fixture_identity"] = json!(format!("fixture:{}", identity::blob_digest(&bytes)));
    data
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
        return Err(Error("STALE_STARTUP_FIXTURE_ARTIFACT"));
    }
    for file in data["source_files"]
        .as_array()
        .ok_or(Error("STALE_STARTUP_FIXTURE_ARTIFACT"))?
    {
        performance::raw(root, file, remaining)?;
    }
    Ok(data["fixture_identity"]
        .as_str()
        .ok_or(Error("STALE_STARTUP_FIXTURE_ARTIFACT"))?
        .to_owned())
}
