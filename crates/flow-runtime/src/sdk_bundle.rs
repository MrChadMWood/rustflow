//! One SDK source inventory, encoded without archive extraction. The Linux
//! adapter seals an anonymous file before it can be transferred to a worker.
use flow_model::{
    Error, Limits, identity,
    profile::OperationalProfile,
    sdk_bundle::{SdkBundleBudget, SdkBundleManifest},
};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
};

pub const LOADER: &str = include_str!("../../../python/flow_sdk/_bundle.py");
pub(crate) const AUTHORING_SOURCE: &str = include_str!("../../../python/flow_sdk/authoring.py");
pub const BUDGET_SOURCE: &str = include_str!("../../../contracts/sdk-bundle-budget.json");
pub const RECEIVER: &str = include_str!("../../../python/rustflow_worker/sdk_handle.py");
const SOURCES: &[(&str, &[u8])] = &[
    (
        "flow_sdk/__init__.py",
        include_bytes!("../../../python/flow_sdk/__init__.py"),
    ),
    ("flow_sdk/_bundle.py", LOADER.as_bytes()),
    (
        "flow_sdk/_dependency.py",
        include_bytes!("../../../python/flow_sdk/_dependency.py"),
    ),
    (
        "flow_sdk/_inbox_resolution.py",
        include_bytes!("../../../python/flow_sdk/_inbox_resolution.py"),
    ),
    (
        "flow_sdk/_locations.py",
        include_bytes!("../../../python/flow_sdk/_locations.py"),
    ),
    (
        "flow_sdk/_manifest.py",
        include_bytes!("../../../python/flow_sdk/_manifest.py"),
    ),
    (
        "flow_sdk/_native.py",
        include_bytes!("../../../python/flow_sdk/_native.py"),
    ),
    (
        "flow_sdk/_prepared.py",
        include_bytes!("../../../python/flow_sdk/_prepared.py"),
    ),
    (
        "flow_sdk/_protected_recovery.py",
        include_bytes!("../../../python/flow_sdk/_protected_recovery.py"),
    ),
    ("flow_sdk/authoring.py", AUTHORING_SOURCE.as_bytes()),
    (
        "flow_sdk/blueprint.py",
        include_bytes!("../../../python/flow_sdk/blueprint.py"),
    ),
    (
        "flow_sdk/client.py",
        include_bytes!("../../../python/flow_sdk/client.py"),
    ),
    (
        "flow_sdk/observations.py",
        include_bytes!("../../../python/flow_sdk/observations.py"),
    ),
    (
        "flow_sdk/prepare.py",
        include_bytes!("../../../python/flow_sdk/prepare.py"),
    ),
];

pub struct SdkPackage {
    manifest: Value,
    bytes: Vec<u8>,
    description: Value,
}

fn package_budget() -> Result<(SdkBundleBudget, Value), Error> {
    let value: Value =
        serde_json::from_str(BUDGET_SOURCE).map_err(|_| Error("INVALID_SDK_BUNDLE_BUDGET"))?;
    if value["schema_version"] != 1 || value["scope"] != "SDK_PACKAGE_V1_LINUX_SEALED_HANDLE" {
        return Err(Error("INVALID_SDK_BUNDLE_BUDGET"));
    }
    let limits = value["limits"].clone();
    let number = |name: &str| {
        limits[name]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| *n > 0)
            .ok_or(Error("INVALID_SDK_BUNDLE_BUDGET"))
    };
    Ok((
        SdkBundleBudget {
            modules: number("modules")?,
            module_bytes: number("module_bytes")?,
            total_bytes: number("total_bytes")?,
            manifest_bytes: number("manifest_bytes")?,
            path_bytes: number("path_bytes")?,
        },
        limits,
    ))
}

impl SdkPackage {
    /// Content and identity only. A worker description also needs the search
    /// paths independently selected by the native gate.
    pub fn shipped(profile: &OperationalProfile) -> Result<Self, Error> {
        let (budget, limits) = package_budget()?;
        let structural = Limits {
            bytes: budget.manifest_bytes.min(profile.limits.bytes),
            ..profile.limits
        };
        let mut manifest = json!({"schema_version":1,"protocol_major":1,
            "modules":SOURCES.iter().map(|(path,bytes)|json!({"path":path,"sha256":identity::blob_digest(bytes),"size_bytes":bytes.len().to_string()})).collect::<Vec<_>>(),
            "entrypoints":{"installed":"flow_sdk","builder":"flow_sdk.authoring","worker":"flow_sdk.authoring"}});
        manifest["bundle_id"] = identity::content_id("fingerprint", &manifest, structural)?.into();
        let parsed = SdkBundleManifest::parse(&manifest, budget, structural)?;
        parsed.verify(SOURCES)?;
        let header = identity::canonical(&manifest, structural)?;
        let total = parsed
            .total_bytes()
            .checked_add(header.len())
            .and_then(|n| n.checked_add(12))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        // Account package representations inside, rather than in addition to,
        // the existing invocation reservation. This is not a hard RSS claim.
        if total
            .checked_mul(4)
            .is_none_or(|n| n > profile.limit("memory_reservation_bytes").unwrap_or(0))
            || profile.limit("live_descriptors")? < 1
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(total)
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        bytes.extend_from_slice(b"RFSKD001");
        bytes.extend_from_slice(
            &u32::try_from(header.len())
                .map_err(|_| Error("RESOURCE_LIMIT"))?
                .to_be_bytes(),
        );
        bytes.extend_from_slice(&header);
        let mut loader_offset = 0;
        for (path, raw) in SOURCES {
            if *path == "flow_sdk/_bundle.py" {
                loader_offset = bytes.len();
            }
            bytes.extend_from_slice(raw);
        }
        let description = json!({"format":1,"bundle_id":manifest["bundle_id"],"sha256":identity::blob_digest(&bytes),
            "size_bytes":bytes.len(),"loader_offset":loader_offset,"loader_bytes":LOADER.len(),"loader_digest":identity::blob_digest(LOADER.as_bytes()),"budget":limits});
        Ok(Self {
            manifest,
            bytes,
            description,
        })
    }

    pub fn manifest(&self) -> &Value {
        &self.manifest
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn description(&self) -> &Value {
        &self.description
    }

    pub(crate) fn with_python_paths(mut self, paths: Value) -> Self {
        self.description["python_paths"] = paths;
        self
    }

    /// Bind the physical SDK probe to explicitly provisioned fixed-lane input.
    #[cfg(target_os = "linux")]
    pub fn shipped_for_fixed_probe(
        profile: &OperationalProfile,
        interpreter: &std::path::Path,
    ) -> Result<(std::path::PathBuf, Self), Error> {
        let package = Self::shipped(profile)?;
        let (path, mut hello) = crate::python_worker::fixed_probe_interpreter(interpreter)?;
        Ok((path, package.with_python_paths(hello["paths"].take())))
    }

    #[cfg(target_os = "linux")]
    pub fn sealed_file(&self) -> Result<File, Error> {
        seal_bytes(
            &self.bytes,
            self.description["sha256"]
                .as_str()
                .ok_or(Error("SDK_BUNDLE_CONTENT_MISMATCH"))?,
        )
    }

    #[cfg(not(target_os = "linux"))]
    pub fn sealed_file(&self) -> Result<File, Error> {
        Err(Error("SDK_HANDLE_UNSUPPORTED"))
    }
}

#[cfg(target_os = "linux")]
/// Transfer native-verified content to a worker without a mutable path.
pub fn seal_bytes(bytes: &[u8], expected_digest: &str) -> Result<File, Error> {
    use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, fcntl_get_seals, memfd_create};
    let fd = memfd_create(
        "rustflow-sdk-v1",
        MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
    )
    .map_err(|_| Error("SDK_HANDLE_UNAVAILABLE"))?;
    let mut file = File::from(fd);
    file.write_all(bytes).map_err(|_| Error("SDK_HANDLE_IO"))?;
    let seals = SealFlags::SEAL | SealFlags::WRITE | SealFlags::SHRINK | SealFlags::GROW;
    fcntl_add_seals(&file, seals).map_err(|_| Error("SDK_HANDLE_UNAVAILABLE"))?;
    if !fcntl_get_seals(&file)
        .map_err(|_| Error("SDK_HANDLE_IO"))?
        .contains(seals)
    {
        return Err(Error("SDK_HANDLE_UNAVAILABLE"));
    }
    file.seek(SeekFrom::Start(0))
        .map_err(|_| Error("SDK_HANDLE_IO"))?;
    let mut digest = identity::BlobHasher::default();
    let mut buffer = [0u8; 65536];
    loop {
        let count = file.read(&mut buffer).map_err(|_| Error("SDK_HANDLE_IO"))?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count])?;
    }
    let (actual, count) = digest.finish();
    if actual != expected_digest || count != bytes.len() as u64 {
        return Err(Error("SDK_BUNDLE_CONTENT_MISMATCH"));
    }
    file.seek(SeekFrom::Start(0))
        .map_err(|_| Error("SDK_HANDLE_IO"))?;
    Ok(file)
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn seal_bytes(_: &[u8], _: &str) -> Result<File, Error> {
    Err(Error("SDK_HANDLE_UNSUPPORTED"))
}

/// Transfer exactly one already-prepared descriptor on the existing private
/// stream. The caller retains ownership and its existing deadline/backpressure
/// supervision. This helper conveys no execution or metadata-writer permission.
pub fn send_descriptor(
    stream: &std::os::unix::net::UnixStream,
    file: &File,
) -> std::io::Result<()> {
    use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg};
    use std::{io::IoSlice, mem::MaybeUninit, os::fd::AsFd};
    let fds = [file.as_fd()];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut ancillary = SendAncillaryBuffer::new(&mut space);
    if !ancillary.push(SendAncillaryMessage::ScmRights(&fds)) {
        return Err(std::io::Error::other("SDK_HANDLE_CONTROL_CAPACITY"));
    }
    let count = sendmsg(
        stream,
        &[IoSlice::new(b"S")],
        &mut ancillary,
        SendFlags::NOSIGNAL,
    )?;
    if count != 1 {
        return Err(std::io::Error::other("SDK_HANDLE_TRANSFER"));
    }
    Ok(())
}
