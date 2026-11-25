//! Fixed 100-node reference and observer boundary, not native workflow performance.
use crate::{
    evidence_io::{self, EvidenceRoot},
    performance,
};
use flow_model::{Error, Limits, identity};
use serde_json::{Value, json};

pub const ARTIFACT: &str = "benchmarks/fixtures/coordinator-v6.json";

pub fn manifest() -> Value {
    let units: Vec<_> = (0..100)
        .map(|ordinal| {
            let key = format!("n{ordinal:03}");
            let payload = key.as_bytes().repeat(1024);
            json!({"key":key,"payload_bytes":payload.len(),"payload_sha256":&identity::blob_digest(&payload)[7..]})
        })
        .collect();
    let mut edges = Vec::with_capacity(900);
    for source in 0..90 {
        let start = (source / 10 + 1) * 10;
        for target in start..start + 10 {
            edges.push([source, target]);
        }
    }
    let files: &[(&str, &[u8])] = &[
        (
            "xtask/src/performance_coordinator_fixture.rs",
            include_bytes!("performance_coordinator_fixture.rs"),
        ),
        (
            "xtask/src/performance_fixture.rs",
            include_bytes!("performance_fixture.rs"),
        ),
        ("xtask/src/performance.rs", include_bytes!("performance.rs")),
        ("xtask/src/evidence_io.rs", include_bytes!("evidence_io.rs")),
        (
            "benchmarks/fixtures/coordinator-v1.md",
            include_bytes!("../../benchmarks/fixtures/coordinator-v1.md"),
        ),
        (
            "benchmarks/memory/linux_memory.py",
            include_bytes!("../../benchmarks/memory/linux_memory.py"),
        ),
        (
            "tools/prepare_coordinator_fixture.py",
            include_bytes!("../../tools/prepare_coordinator_fixture.py"),
        ),
    ];
    let sources: Vec<_> = files.iter().map(|(path, bytes)| {
        json!({"path":path,"sha256":&identity::blob_digest(bytes)[7..],"size_bytes":bytes.len()})
    }).collect();
    let mut data = json!({"schema_version":1,"artifact_path":ARTIFACT,
        "fixture_kind":"COORDINATOR_100_REFERENCE_NOT_NATIVE_EXECUTION",
        "definition":{"node_count":100,"edge_count":900,"units":units,"edges":edges,
            "fresh_worker_concurrency":2,"payload_encoding":"ASCII_KEY_REPEATED_1024",
            "required_outputs":100,"required_checks":100,"expected_executed_units":100,
            "expected_completed_units":100,"browser_started":false,"browser_capability_required":true,
            "essential_evidence":"ALWAYS_ON","native_lifecycle":"NOT_RUN"},
        "measurement_boundary":{"primary_quantity":"NATIVE_COORDINATOR_HIGH_WATER_RSS_BYTES",
            "native_high_water_measurement":"NOT_RUN","sampled_observer":"EXPLICIT_INVENTORY_SEQUENTIAL_LINUX_SMAPS_ROLLUP",
            "simultaneous_tree_peak":"NOT_ESTABLISHED","process_tree_complete":false,
            "snapshot_budget_eligible":false,"shared_pages":"COUNTED_PER_PROCESS_NOT_DEDUPLICATED",
            "integration":"TRAPEZOID_MIDPOINT_ESTIMATE_NO_GAP_BRIDGING",
            "observer_overhead_calibrated":false},
        "source_files":sources,"native_execution_qualified":false,"performance_qualified":false});
    let bytes = identity::canonical(
        &data,
        Limits {
            bytes: evidence_io::JSON_CAP,
            depth: 32,
            nodes: 131072,
            integer_digits: 20,
        },
    )
    .expect("fixed bounded coordinator definition");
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
        return Err(Error("STALE_COORDINATOR_FIXTURE_ARTIFACT"));
    }
    for file in data["source_files"]
        .as_array()
        .ok_or(Error("STALE_COORDINATOR_FIXTURE_ARTIFACT"))?
    {
        performance::raw(root, file, remaining)?;
    }
    Ok(data["fixture_identity"]
        .as_str()
        .ok_or(Error("STALE_COORDINATOR_FIXTURE_ARTIFACT"))?
        .to_owned())
}
