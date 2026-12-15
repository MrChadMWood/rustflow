//! Real sealed package handles, with no reusable worker or pathname authority.
use flow_model::{Limits, identity, profile::OperationalProfile};
use flow_runtime::sdk_bundle::SdkPackage;
use serde_json::Value;
use std::io::{Read, Seek, SeekFrom, Write};

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

#[test]
fn shipped_package_has_exact_manifest_and_independent_size_budget() {
    let package = SdkPackage::shipped(&profile()).unwrap();
    let description = package.description();
    assert!(description.get("python_paths").is_none());
    let manifest = package.manifest();
    assert_eq!(manifest["schema_version"], 1);
    assert_eq!(
        manifest["modules"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["path"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "flow_sdk/__init__.py",
            "flow_sdk/_bundle.py",
            "flow_sdk/_locations.py",
            "flow_sdk/_manifest.py",
            "flow_sdk/_native.py",
            "flow_sdk/_prepared.py",
            "flow_sdk/_protected_recovery.py",
            "flow_sdk/authoring.py",
            "flow_sdk/blueprint.py",
            "flow_sdk/client.py",
            "flow_sdk/observations.py",
            "flow_sdk/prepare.py"
        ]
    );
    assert!(description["size_bytes"].as_u64().unwrap() > 16384);
    assert_eq!(description["bundle_id"], manifest["bundle_id"]);
    let budget = flow_model::sdk_bundle::SdkBundleBudget {
        modules: 64,
        module_bytes: 262144,
        total_bytes: 1048576,
        manifest_bytes: 16384,
        path_bytes: 256,
    };
    flow_model::sdk_bundle::SdkBundleManifest::parse(
        manifest,
        budget,
        Limits {
            bytes: 16384,
            depth: 32,
            nodes: 4096,
            integer_digits: 4096,
        },
    )
    .unwrap();
    let bytes = package.bytes();
    assert_eq!(description["sha256"], identity::blob_digest(bytes));
    assert_eq!(&bytes[..8], b"RFSKD001");
    let length = u32::from_be_bytes(bytes[8..12].try_into().unwrap()) as usize;
    let retained: Value = serde_json::from_slice(&bytes[12..12 + length]).unwrap();
    assert_eq!(&retained, manifest);
    let mut offset = 12 + length;
    for module in manifest["modules"].as_array().unwrap() {
        let size = module["size_bytes"]
            .as_str()
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let raw = &bytes[offset..offset + size];
        assert_eq!(module["sha256"], identity::blob_digest(raw));
        match module["path"].as_str().unwrap() {
            "flow_sdk/_manifest.py" => {
                assert_eq!(raw, include_bytes!("../../../python/flow_sdk/_manifest.py"))
            }
            "flow_sdk/_protected_recovery.py" => assert_eq!(
                raw,
                include_bytes!("../../../python/flow_sdk/_protected_recovery.py")
            ),
            "flow_sdk/authoring.py" => {
                assert_eq!(raw, include_bytes!("../../../python/flow_sdk/authoring.py"))
            }
            "flow_sdk/blueprint.py" => {
                assert_eq!(raw, include_bytes!("../../../python/flow_sdk/blueprint.py"))
            }
            "flow_sdk/observations.py" => {
                assert_eq!(
                    raw,
                    include_bytes!("../../../python/flow_sdk/observations.py")
                )
            }
            "flow_sdk/prepare.py" => {
                assert_eq!(raw, include_bytes!("../../../python/flow_sdk/prepare.py"))
            }
            _ => {}
        }
        offset += size;
    }
    assert_eq!(offset, bytes.len());
}

#[test]
fn sealed_handle_refuses_write_resize_and_seal_removal_with_exact_readback() {
    let package = SdkPackage::shipped(&profile()).unwrap();
    let mut file = package.sealed_file().unwrap();
    assert!(file.write_all(b"changed").is_err());
    assert!(file.set_len(0).is_err());
    assert!(file.set_len(package.bytes().len() as u64 + 1).is_err());
    file.seek(SeekFrom::Start(0)).unwrap();
    let mut actual = Vec::new();
    file.read_to_end(&mut actual).unwrap();
    assert_eq!(actual, package.bytes());
    use rustix::fs::{SealFlags, fcntl_add_seals, fcntl_get_seals};
    let seals = SealFlags::SEAL | SealFlags::WRITE | SealFlags::SHRINK | SealFlags::GROW;
    assert_eq!(fcntl_get_seals(&file).unwrap() & seals, seals);
    assert!(fcntl_add_seals(&file, SealFlags::empty()).is_err());
}

#[test]
fn shipped_package_charges_four_complete_containers_to_the_invocation() {
    let mut selected = profile();
    let package = SdkPackage::shipped(&selected).unwrap();
    let required = 4 * package.bytes().len();
    // Diagnostic boundary around the current package, not a replacement profile.
    selected.payload["limits"]["memory_reservation_bytes"] = (required - 1).to_string().into();
    assert_eq!(
        SdkPackage::shipped(&selected).err(),
        Some(flow_model::Error("RESOURCE_LIMIT"))
    );
    selected.payload["limits"]["memory_reservation_bytes"] = required.to_string().into();
    let exact = SdkPackage::shipped(&selected).unwrap();
    assert_eq!(exact.bytes(), package.bytes());
    assert_eq!(exact.description(), package.description());
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires the pinned Linux bootstrap interpreter"]
fn current_sealed_package_preserves_live_verification_representations_before_install() {
    use flow_runtime::sdk_bundle::{RECEIVER, send_descriptor};
    use std::{os::fd::OwnedFd, os::unix::net::UnixStream, path::Path, process::Command};

    let input =
        std::env::var_os("RUSTFLOW_TEST_FIXED_PYTHON").expect("supply the fixed interpreter");
    let (path, package) =
        SdkPackage::shipped_for_fixed_probe(&profile(), Path::new(&input)).unwrap();
    let file = package.sealed_file().unwrap();
    let (parent, child) = UnixStream::pair().unwrap();
    let probe = Command::new(path)
        .args([
            "-I",
            "-S",
            "-B",
            "-c",
            include_str!("support/sdk_bundle_live.py"),
            RECEIVER,
            &package.description().to_string(),
        ])
        .env_clear()
        .stdin(OwnedFd::from(child))
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    send_descriptor(&parent, &file).unwrap();
    let output = probe.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let observed: Value = serde_json::from_slice(&output.stdout).unwrap();
    let encoded = package.bytes();
    let manifest_bytes = u32::from_be_bytes(encoded[8..12].try_into().unwrap()) as usize;
    assert_eq!(observed["container_bytes"], encoded.len());
    assert_eq!(observed["manifest_bytes"], manifest_bytes);
    assert_eq!(
        observed["member_source_bytes"],
        encoded.len() - 12 - manifest_bytes
    );
    assert_eq!(
        observed["compiled_modules"],
        package.manifest()["modules"].as_array().unwrap().len()
    );
    // The native container and sealed file were still owned during verification.
    assert_eq!(file.metadata().unwrap().len(), encoded.len() as u64);
    println!(
        "current package {}: {observed}",
        package.manifest()["bundle_id"]
    );
}
