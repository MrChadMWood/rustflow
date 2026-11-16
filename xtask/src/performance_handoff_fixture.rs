//! PB-14 reference byte identity, not native artifact installation or RSS proof.
use crate::{
    evidence_io::{self, EvidenceRoot},
    performance,
};
use flow_model::{Error, Limits, identity};
use serde_json::{Value, json};

pub const ARTIFACT: &str = "benchmarks/fixtures/handoff-v4.json";
pub const REFERENCE_PAIR: &str =
    "qualification/progress/LF-T044/handoff-reference-files/actual-handoff-reference-pair.json";

pub fn manifest() -> Value {
    let files: &[(&str, &[u8])] = &[
        (
            "xtask/src/performance_handoff_fixture.rs",
            include_bytes!("performance_handoff_fixture.rs"),
        ),
        (
            "xtask/src/performance_fixture.rs",
            include_bytes!("performance_fixture.rs"),
        ),
        ("xtask/src/performance.rs", include_bytes!("performance.rs")),
        ("xtask/src/evidence_io.rs", include_bytes!("evidence_io.rs")),
        (
            "benchmarks/artifacts/reference.py",
            include_bytes!("../../benchmarks/artifacts/reference.py"),
        ),
        (
            "benchmarks/fixtures/handoff-v1.md",
            include_bytes!("../../benchmarks/fixtures/handoff-v1.md"),
        ),
        (
            "tools/prepare_handoff_fixture.py",
            include_bytes!("../../tools/prepare_handoff_fixture.py"),
        ),
        (
            "tests/fixtures/process_tree/handoff_mutator.py",
            include_bytes!("../../tests/fixtures/process_tree/handoff_mutator.py"),
        ),
        (
            REFERENCE_PAIR,
            include_bytes!(
                "../../qualification/progress/LF-T044/handoff-reference-files/actual-handoff-reference-pair.json"
            ),
        ),
    ];
    let sources: Vec<_> = files.iter().map(|(path, bytes)| {
        json!({"path":path,"sha256":&identity::blob_digest(bytes)[7..],"size_bytes":bytes.len()})
    }).collect();
    // Observed full-volume reference digests, not inferred from file lengths.
    // The retained pair binds their actual generation, two rereads and cleanup.
    let mut data = json!({"schema_version":1,"artifact_path":ARTIFACT,
        "fixture_kind":"PB14_REFERENCE_BYTES_NOT_NATIVE_DURABLE_HANDOFF",
        "definition":{"sizes_bytes":[1048576_u64,5368709120_u64],"block_bytes":65536,"word_bytes":32,
            "word":"SHA256_DOMAIN_NUL_LE_U64_BLOCK_ORDINAL","domain":"rustflow-pb14-reference-v1",
            "word_repetitions":2048,"compressible_pattern":true,"writer":"CREATE_ONLY_FULL_LOGICAL_WRITES_FSYNC_FILE_AND_DIRECTORY",
            "verification":"REOPEN_SIZE_TYPE_OWNER_LINK_PATTERN_FULL_DIGEST_AND_FSTAT_STABILITY",
            "generator_payload_buffer_bound_bytes":65536,"verifier_payload_buffer_bound_bytes":131072,
            "native_lifecycle":"NOT_RUN","native_durable_reference":"NOT_RUN","single_pass_optimization":"NOT_RUN"},
        "reference_payloads":[
            {"size_bytes":1048576_u64,"sha256":"ef01cc2afdfd59af98b2bd228be4dacf25e62ce5aff44c2ddac4b99c64eb7f40"},
            {"size_bytes":5368709120_u64,"sha256":"98c9238861d2297ff8259e1ce895abce1904aee0bb48303b75be50b4228dd683"}],
        "reference_pair_source":REFERENCE_PAIR,
        "measurement_boundary":{"reference_io":"OBSERVED_NOT_NATIVE_HANDOFF","rss_delta_qualified":false,
            "native_quiescence":"NOT_RUN","payload_sized_ipc_exclusion":"NOT_RUN",
            "native_object_install_race":"NOT_RUN","whole_process_tree_memory":"NOT_ESTABLISHED",
            "buffer_bounds_are_not_rss_limits":true,"approval_authenticity_proven":false},
        "source_files":sources,"native_handoff_qualified":false,"performance_qualified":false});
    let bytes = identity::canonical(
        &data,
        Limits {
            bytes: evidence_io::JSON_CAP,
            depth: 32,
            nodes: 131072,
            integer_digits: 20,
        },
    )
    .expect("fixed bounded handoff reference definition");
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
        return Err(Error("STALE_HANDOFF_FIXTURE_ARTIFACT"));
    }
    for file in data["source_files"]
        .as_array()
        .ok_or(Error("STALE_HANDOFF_FIXTURE_ARTIFACT"))?
    {
        performance::raw(root, file, remaining)?;
    }
    Ok(data["fixture_identity"]
        .as_str()
        .ok_or(Error("STALE_HANDOFF_FIXTURE_ARTIFACT"))?
        .to_owned())
}
