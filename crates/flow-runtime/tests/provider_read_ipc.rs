#![cfg(target_os = "linux")]

use flow_model::{Error, artifact_ref::ArtifactRef, identity::blob_digest};
use flow_runtime::provider_read::{ProviderReadEndpoint, ProviderReadRoles};
use flow_store::artifact_verification::{
    S3VersionReadError, S3VersionReader, read_configured_s3_version,
};
use std::{
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

const WORKSPACE: &str = "workspace:r128:abababababababababababababababab";
const BUCKET: &str = "provider-read-fixture";
const VERSION: &str = "fixture+1/=";

fn fds() -> Vec<(std::ffi::OsString, std::path::PathBuf)> {
    let mut fds = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .map(Result::unwrap)
        .map(|entry| (entry.file_name(), std::fs::read_link(entry.path()).unwrap()))
        .collect::<Vec<_>>();
    fds.sort();
    fds
}

#[test]
#[ignore = "requires unprivileged Linux user namespaces and subordinate UID/GID mappings"]
fn provider_python_roles() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let status = Command::new("unshare")
        .args([
            "--user",
            "--map-root-user",
            "--map-auto",
            "python3",
            "-B",
            "-m",
            "tools.tests.native_provider_read_subprocess",
        ])
        .arg(std::env::current_exe().unwrap())
        .current_dir(root)
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
#[ignore = "spawned with fixture role credentials by provider_python_roles"]
fn provider_native_role() {
    let endpoint = std::env::var("NATIVE_PROVIDER_FIXTURE_ENDPOINT").unwrap();
    let scenario = std::env::var("NATIVE_PROVIDER_FIXTURE_CASE").unwrap();
    let cap = Instant::now() + Duration::from_secs(3);
    let data = b"provider fixture\0".repeat(5000);
    let count = data.len() as u64;
    let reference =
        ArtifactRef::s3(WORKSPACE, &blob_digest(&data), count, BUCKET, VERSION).unwrap();
    let baseline = fds();
    let provider = ProviderReadEndpoint::new(
        Path::new(&endpoint),
        ProviderReadRoles {
            provider_uid: 1,
            caller_uid: 2,
            task_uid: 3,
        },
        WORKSPACE,
        BUCKET,
    )
    .unwrap();
    let reader = provider.bind(&reference).unwrap();
    let object = reference.s3_object().unwrap();
    // These trait calls must refuse before touching the one-connection endpoint.
    for (key, version, limit) in [
        ("wrong-key", VERSION, count),
        (object.key.as_str(), "wrong-version", count),
        (object.key.as_str(), VERSION, count - 1),
    ] {
        assert!(matches!(
            reader.get_version(key, version, limit, cap),
            Err(S3VersionReadError::Unverified)
        ));
    }
    // A verifier's cap is deliberately larger than the pinned exact count.
    let result = read_configured_s3_version(&reader, &reference, count + 17, cap);
    match scenario.as_str() {
        "verified" => assert_eq!(result.unwrap(), data),
        "corrupt" => assert_eq!(result.unwrap_err(), Error("ARTIFACT_DIGEST_MISMATCH")),
        "missing" => assert_eq!(result.unwrap_err(), Error("ARTIFACT_UNAVAILABLE")),
        "wrong-peer" => assert_eq!(result.unwrap_err(), Error("ARTIFACT_IO")),
        _ => panic!("unknown fixture case"),
    }
    assert_eq!(fds(), baseline, "exchanges must not leak descriptors");
}
