//! Synthetic archive inventory identity, never product packaging/install/license proof.
use crate::{
    evidence_io::{self, EvidenceRoot},
    performance,
};
use flow_model::{Error, Limits, identity};
use serde_json::{Value, json};

pub const NATIVE_ARTIFACT: &str = "benchmarks/fixtures/distribution-native-v2.json";
pub const WEB_ARTIFACT: &str = "benchmarks/fixtures/distribution-web-v2.json";
pub const REFERENCE_CASES: &str = "qualification/progress/LF-T044/distribution-reference-inventory/actual-distribution-reference-cases.json";

pub fn manifest(web: bool) -> Value {
    let files: &[(&str, &[u8])] = &[
        (
            "xtask/src/performance_distribution_fixture.rs",
            include_bytes!("performance_distribution_fixture.rs"),
        ),
        (
            "xtask/src/performance_fixture.rs",
            include_bytes!("performance_fixture.rs"),
        ),
        ("xtask/src/performance.rs", include_bytes!("performance.rs")),
        ("xtask/src/evidence_io.rs", include_bytes!("evidence_io.rs")),
        (
            "benchmarks/distribution/reference.py",
            include_bytes!("../../benchmarks/distribution/reference.py"),
        ),
        (
            "benchmarks/fixtures/distribution-v1.md",
            include_bytes!("../../benchmarks/fixtures/distribution-v1.md"),
        ),
        (
            "tools/prepare_distribution_fixture.py",
            include_bytes!("../../tools/prepare_distribution_fixture.py"),
        ),
        (
            REFERENCE_CASES,
            include_bytes!(
                "../../qualification/progress/LF-T044/distribution-reference-inventory/actual-distribution-reference-cases.json"
            ),
        ),
    ];
    let sources: Vec<_> = files.iter().map(|(path, bytes)| {
        json!({"path":path,"sha256":&identity::blob_digest(bytes)[7..],"size_bytes":bytes.len()})
    }).collect();
    let observed = evidence_io::parse(include_bytes!("../../qualification/progress/LF-T044/distribution-reference-inventory/actual-distribution-reference-cases.json"))
        .expect("fixed bounded reviewed synthetic archive observations");
    let case = &observed["cases"][usize::from(web)];
    let checked = &case["verification"];
    let mut roles = vec![
        "BUILD_MANIFEST",
        "CAPABILITIES",
        "NATIVE_BINARY",
        "NOTICES",
        "SCHEMAS",
        "SDK",
        "WORKER_BOOTSTRAP",
    ];
    if web {
        roles.extend(["WEB_HTML", "WEB_SCRIPT", "WEB_STYLE"]);
    }
    roles.sort_unstable();
    let variant = if web { "NATIVE_SDK_WEB" } else { "NATIVE_SDK" };
    let mut data = json!({"schema_version":1,"artifact_path":if web {WEB_ARTIFACT} else {NATIVE_ARTIFACT},
        "fixture_kind":"SYNTHETIC_ARCHIVE_INVENTORY_NOT_PRODUCT_DISTRIBUTION",
        "definition":{"variant":variant,"browser_capability_required":true,
            "browser_delivery":if web {"BUNDLED_WEB_ASSETS"} else {"EMBEDDED_IN_NATIVE"},
            "required_roles":roles,"archive_profile":"FINITE_CLASSIC_ZIP_PASSIVE_REFERENCE_ONLY",
            "archive_cap_bytes":8388608,"decoded_cap_bytes":8388608,"member_cap_bytes":2097152,"member_count_cap":32,
            "central_directory_cap_bytes":16384,"maximum_read_request_bytes":65558,
            "product_build":"NOT_AVAILABLE","install_qualification":"NOT_RUN","notice_permission_qualification":"NOT_RUN"},
        "reference_cases_source":REFERENCE_CASES,
        "reference_archive":{"archive_sha256":checked["archive_sha256"],"encoded_archive_bytes":checked["encoded_archive_bytes"],
            "compressed_member_bytes":checked["compressed_member_bytes"],"zip_overhead_bytes":checked["zip_overhead_bytes"],
            "declared_decoded_bytes":checked["declared_decoded_bytes"]},
        "member_inventory":checked["members"],
        "reference_codec_runtime":{"python_version":case["generation"]["python_version"],"zlib_build_version":case["generation"]["zlib_build_version"],
            "zlib_runtime_version":case["generation"]["zlib_runtime_version"]},
        "measurement_boundary":{"scope":"SYNTHETIC_PASSIVE_INVENTORY_ONLY","actual_product_artifact":"NOT_AVAILABLE",
            "clean_image_install":"NOT_RUN","browser_functionality":"NOT_RUN","lfar_zip_import":"UNSUPPORTED",
            "approval_authenticity_proven":false},
        "source_files":sources,"product_distribution_qualified":false,"performance_qualified":false,"license_approved":false});
    let bytes = identity::canonical(
        &data,
        Limits {
            bytes: evidence_io::JSON_CAP,
            depth: 32,
            nodes: 131072,
            integer_digits: 20,
        },
    )
    .expect("fixed bounded synthetic distribution definition");
    data["fixture_identity"] = json!(format!("fixture:{}", identity::blob_digest(&bytes)));
    data
}

pub(crate) fn validate_artifact(
    root: &EvidenceRoot,
    remaining: &mut usize,
    web: bool,
) -> Result<String, Error> {
    let path = if web { WEB_ARTIFACT } else { NATIVE_ARTIFACT };
    let bytes = root.read(path, evidence_io::JSON_CAP.min(*remaining))?;
    *remaining = remaining
        .checked_sub(bytes.len())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let data = evidence_io::parse(&bytes)?;
    if data != manifest(web) {
        return Err(Error("STALE_DISTRIBUTION_FIXTURE_ARTIFACT"));
    }
    for file in data["source_files"]
        .as_array()
        .ok_or(Error("STALE_DISTRIBUTION_FIXTURE_ARTIFACT"))?
    {
        performance::raw(root, file, remaining)?;
    }
    Ok(data["fixture_identity"]
        .as_str()
        .ok_or(Error("STALE_DISTRIBUTION_FIXTURE_ARTIFACT"))?
        .to_owned())
}
