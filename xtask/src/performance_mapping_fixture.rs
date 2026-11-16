//! Finite ASCII key-spool reference identity; no native mapping lifecycle or RSS proof.
use crate::{
    evidence_io::{self, EvidenceRoot},
    performance,
};
use flow_model::{Error, Limits, identity};
use serde_json::{Value, json};

pub const ARTIFACT: &str = "benchmarks/fixtures/mapping-v3.json";
pub const REFERENCE_CASES: &str =
    "qualification/progress/LF-T044/mapping-reference-spools/actual-mapping-reference-cases.json";

pub fn manifest() -> Value {
    let files: &[(&str, &[u8])] = &[
        (
            "xtask/src/performance_mapping_fixture.rs",
            include_bytes!("performance_mapping_fixture.rs"),
        ),
        (
            "xtask/src/performance_fixture.rs",
            include_bytes!("performance_fixture.rs"),
        ),
        ("xtask/src/performance.rs", include_bytes!("performance.rs")),
        ("xtask/src/evidence_io.rs", include_bytes!("evidence_io.rs")),
        (
            "benchmarks/mapping/reference.py",
            include_bytes!("../../benchmarks/mapping/reference.py"),
        ),
        (
            "benchmarks/fixtures/mapping-v1.md",
            include_bytes!("../../benchmarks/fixtures/mapping-v1.md"),
        ),
        (
            "tools/prepare_mapping_fixture.py",
            include_bytes!("../../tools/prepare_mapping_fixture.py"),
        ),
        (
            REFERENCE_CASES,
            include_bytes!(
                "../../qualification/progress/LF-T044/mapping-reference-spools/actual-mapping-reference-cases.json"
            ),
        ),
    ];
    let sources: Vec<_> = files.iter().map(|(path, bytes)| {
        json!({"path":path,"sha256":&identity::blob_digest(bytes)[7..],"size_bytes":bytes.len()})
    }).collect();
    // Digests are from actual physical reference spools, not lazy row counts.
    let spools: Vec<_> = [
        ("million", "1000000", "8000000", "92705aebc29411f53ee55d585ba9c1724c4fc515a710c4dfa659a10eacde9035", "VALIDATED_REFERENCE_KEYS"),
        ("late-duplicate", "1000000", "8000000", "87a076cca5aa4bd5c4e3de907ae31eebc461cdc063e01201628ec6a0a5554cff", "REJECTED"),
        ("cross-product", "1000000", "8000000", "92705aebc29411f53ee55d585ba9c1724c4fc515a710c4dfa659a10eacde9035", "VALIDATED_REFERENCE_KEYS"),
        ("reverse", "10000", "80000", "d52c551d633bb45115a95c724af43d8ad2059e75acb4e436e7eca72a1b9582ea", "VALIDATED_REFERENCE_KEYS"),
        ("empty", "0", "0", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "VALIDATED_REFERENCE_KEYS"),
    ].iter().map(|(label, count, size, sha, status)| {
        let mut value = json!({"label":label,"row_count":count,"size_bytes":size,"sha256":sha,"expected_status":status});
        if *label == "late-duplicate" {
            value["expected_error"] = json!("MAPPING_DUPLICATE_KEY");
            value["first_row_ordinal"] = json!("0");
            value["duplicate_row_ordinal"] = json!("999999");
        }
        value
    }).collect();
    let mut data = json!({"schema_version":1,"artifact_path":ARTIFACT,
        "fixture_kind":"PB05_FINITE_ASCII_KEY_SPOOL_NOT_NATIVE_LIFECYCLE",
        "definition":{"row_bytes":8,"key_encoding":"ASCII_K_PLUS_7_DECIMAL_DOMAIN_0_999999",
            "maximum_rows":"1000000","strata":["0","1","100","10000","1000000"],
            "variants":["ORDERED","REVERSED","LATE_DUPLICATE","CROSS_PRODUCT","EXPLICIT_CONTROL"],
            "cross_product_dimensions":["1000","1000"],"index_bytes":125000,"payload_buffer_bound_bytes":65536,
            "source_order":"FILE_ROW_ORDINAL","duplicate_lookup":"DISCLOSED_BOUNDED_SECOND_READ",
            "native_lifecycle":"NOT_RUN","arbitrary_typed_keys":"NOT_QUALIFIED"},
        "reference_spools":spools,"reference_cases_source":REFERENCE_CASES,
        "measurement_boundary":{"scope":"FINITE_ASCII_REFERENCE_ADMISSION_ONLY","rss_qualified":false,
            "native_sealed_expansion":"NOT_RUN","native_workers":"NOT_RUN","full_pb05":"NOT_QUALIFIED",
            "buffer_and_index_bounds_are_not_rss_limits":true,"approval_authenticity_proven":false},
        "source_files":sources,"dispatch_authorized":false,"native_mapping_qualified":false,"performance_qualified":false});
    let bytes = identity::canonical(
        &data,
        Limits {
            bytes: evidence_io::JSON_CAP,
            depth: 32,
            nodes: 131072,
            integer_digits: 20,
        },
    )
    .expect("fixed bounded mapping reference definition");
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
        return Err(Error("STALE_MAPPING_FIXTURE_ARTIFACT"));
    }
    for file in data["source_files"]
        .as_array()
        .ok_or(Error("STALE_MAPPING_FIXTURE_ARTIFACT"))?
    {
        performance::raw(root, file, remaining)?;
    }
    Ok(data["fixture_identity"]
        .as_str()
        .ok_or(Error("STALE_MAPPING_FIXTURE_ARTIFACT"))?
        .to_owned())
}
