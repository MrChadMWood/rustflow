#![cfg(target_os = "linux")]

use flow_model::{Error, artifact_ref::ArtifactRef, identity::blob_digest};
use flow_runtime::provider_read::{ProviderReadEndpoint, ProviderReadRoles};
use flow_runtime::provider_upload::{
    ProviderUploadEndpoint, ProviderUploadIdentity, ProviderUploadOutcome,
};
use flow_store::artifact_verification::{
    S3VersionReadError, S3VersionReader, read_configured_s3_version,
};
use rustix::{
    fd::AsFd,
    fs::{self, MemfdFlags, Mode, SealFlags, SeekFrom},
};
use std::{
    io::Write,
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
    check_python_roles("read");
}

#[test]
#[ignore = "requires unprivileged Linux user namespaces and subordinate UID/GID mappings"]
fn provider_python_upload_roles() {
    check_python_roles("upload");
}

#[test]
#[ignore = "requires Linux user/network namespaces and a provisioned Botocore helper"]
fn provider_python_supervised_roles() {
    check_python_roles("supervised");
}

fn check_python_roles(mode: &str) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut command = Command::new("unshare");
    command.args(["--user", "--map-root-user", "--map-auto"]);
    if mode == "supervised" {
        command.arg("--net");
        command.arg(std::env::var_os("NATIVE_PROVIDER_FIXTURE_PYTHON").unwrap_or("python3".into()));
    } else {
        command.arg("python3");
    }
    let status = command
        .args(["-B", "-m", "tools.tests.native_provider_read_subprocess"])
        .arg(std::env::current_exe().unwrap())
        .arg(mode)
        .current_dir(root)
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
#[ignore = "spawned with fixture role credentials by the upload and supervised fixtures"]
fn provider_native_upload_role() {
    use ProviderUploadOutcome::*;
    let endpoint = std::env::var("NATIVE_PROVIDER_FIXTURE_ENDPOINT").unwrap();
    let scenario = std::env::var("NATIVE_PROVIDER_FIXTURE_CASE").unwrap();
    let path = Path::new(&endpoint);
    let read_endpoint = std::env::var_os("NATIVE_PROVIDER_FIXTURE_READ_ENDPOINT");
    let seconds = if scenario.starts_with("supervised-") {
        8
    } else {
        3
    };
    let deadline = Instant::now() + Duration::from_secs(seconds);
    let data = b"provider fixture\0".repeat(5000);
    let digest = blob_digest(&data);
    let wrong_digest = blob_digest(b"not the staged bytes");
    let count = data.len() as u64;
    let identity = ProviderUploadIdentity {
        workspace: WORKSPACE,
        bucket: BUCKET,
        blob_digest: if scenario == "upload-rejected" {
            &wrong_digest
        } else {
            &digest
        },
        byte_count: count,
    };
    let baseline = fds();
    let stage = fs::memfd_create(
        "native-provider-upload-fixture",
        MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
    )
    .unwrap();
    fs::fchmod(&stage, Mode::RUSR | Mode::WUSR).unwrap();
    let mut stage = std::fs::File::from(stage);
    stage.write_all(&data).unwrap();
    fs::fcntl_add_seals(
        &stage,
        SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK,
    )
    .unwrap();
    let roles = || ProviderReadRoles {
        provider_uid: 1,
        caller_uid: 2,
        task_uid: 3,
    };
    let upload = ProviderUploadEndpoint::new(path, roles(), WORKSPACE, BUCKET).unwrap();

    // The listener is waiting for the real upload. These calls must refuse
    // without taking a connection, not just send a request the server rejects.
    for invalid in [
        ProviderUploadIdentity {
            bucket: "different-bucket",
            ..identity
        },
        ProviderUploadIdentity {
            byte_count: count - 1,
            ..identity
        },
    ] {
        assert_eq!(
            upload.upload_once(stage.as_fd(), &invalid, deadline),
            NotSent
        );
    }
    assert_eq!(
        upload.upload_once(stage.as_fd(), &identity, Instant::now()),
        NotSent
    );
    let wrong_local = ProviderUploadEndpoint::new(
        path,
        ProviderReadRoles {
            caller_uid: 3,
            task_uid: 2,
            ..roles()
        },
        WORKSPACE,
        BUCKET,
    )
    .unwrap();
    assert_eq!(
        wrong_local.upload_once(stage.as_fd(), &identity, deadline),
        NotSent
    );
    let outcome = upload.upload_once(stage.as_fd(), &identity, deadline);
    assert_eq!(fs::seek(&stage, SeekFrom::Current(0)).unwrap(), count);
    drop(stage);

    match scenario.as_str() {
        "upload-rejected" => assert_eq!(outcome, Rejected),
        "upload-unknown" => assert_eq!(outcome, OutcomeUnknown),
        "supervised-blocked" => {
            assert_eq!(outcome, OutcomeUnknown);
            assert!(
                Instant::now() < deadline,
                "caller timed out before provider closed"
            );
        }
        "upload-wrong-peer" => assert_eq!(outcome, NotSent),
        "upload-verified"
        | "upload-corrupt"
        | "supervised-verified"
        | "supervised-corrupt"
        | "supervised-missing" => {
            let ProvisionalVersion(actual) = outcome else {
                panic!("expected provisional version, got {outcome:?}");
            };
            assert_eq!(actual, VERSION);
            let reference = ArtifactRef::s3(WORKSPACE, &digest, count, BUCKET, &actual).unwrap();
            let read_path = read_endpoint.as_deref().map(Path::new).unwrap_or(path);
            assert_eq!(read_path != path, scenario.starts_with("supervised-"));
            let read = ProviderReadEndpoint::new(read_path, roles(), WORKSPACE, BUCKET).unwrap();
            let reader = read.bind(&reference).unwrap();
            let result = read_configured_s3_version(&reader, &reference, count + 17, deadline);
            match scenario.as_str() {
                "upload-verified" | "supervised-verified" => assert_eq!(result.unwrap(), data),
                "supervised-missing" => {
                    assert_eq!(result.unwrap_err(), Error("ARTIFACT_UNAVAILABLE"));
                }
                _ => assert_eq!(result.unwrap_err(), Error("ARTIFACT_DIGEST_MISMATCH")),
            }
        }
        _ => panic!("unknown fixture case"),
    }
    assert_eq!(fds(), baseline, "exchanges must not leak descriptors");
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
