//! Private, installer-owned venv binding. No launch operand comes from the plan.

use super::{Error, Result};
use flow_model::identity::BlobHasher;
use std::{
    ffi::OsString,
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

const ENGINE: &str = "flow-local-deferral";
const MODULE: &str = "flow_sdk._local_deferral_worker";
const INIT: &[u8] = b"\"\"\"RustFlow local preview; see flow_sdk.local for the public API.\"\"\"\n";

macro_rules! sdk {
    ($file:literal) => {
        (
            $file,
            include_bytes!(concat!("../../../../../python/flow_sdk/", $file)) as &[u8],
        )
    };
}

// Exact staged executables, including the worker's relative imports. Default
// packaging and this sidecar use the same ordinary module bytes.
const PACKAGE: &[(&str, &[u8])] = &[
    ("__init__.py", INIT),
    sdk!("local.py"),
    sdk!("_local_cli.py"),
    sdk!("_local_object.py"),
    sdk!("_local_repair.py"),
    sdk!("_local_worker.py"),
    sdk!("_local_deferral.py"),
    sdk!("_local_deferral_worker.py"),
    sdk!("_local_deferral_package.py"),
];

fn site_packages() -> Result<PathBuf> {
    let binary = std::env::current_exe().map_err(|_| Error::DeferralPackage)?;
    let package = binary
        .ends_with(Path::new("_bin").join(ENGINE))
        .then_some(binary.as_path())
        .and_then(Path::parent)
        .and_then(Path::parent)
        .filter(|path| path.ends_with("flow_sdk"))
        .ok_or(Error::DeferralPackage)?;
    let site = package.parent().ok_or(Error::DeferralPackage)?;
    if !site.ends_with("site-packages") {
        return Err(Error::DeferralPackage);
    }
    Ok(site.into())
}

fn interpreter(site: &Path) -> Result<PathBuf> {
    let minor = option_env!("RF_DEFERRAL_BUILD_PYTHON_MINOR").ok_or(Error::DeferralPackage)?;
    let version = format!("python3.{minor}");
    let venv = site
        .parent()
        .filter(|path| path.ends_with(version))
        .and_then(Path::parent)
        .filter(|path| path.ends_with("lib"))
        .and_then(Path::parent)
        .filter(|path| path.join("pyvenv.cfg").is_file())
        .ok_or(Error::DeferralPackage)?;
    let python = venv.join("bin/python");
    let meta = fs::metadata(&python).map_err(|_| Error::DeferralPackage)?;
    let limit = 64 * 1024 * 1024;
    if !meta.is_file() || meta.len() > limit {
        return Err(Error::DeferralPackage);
    }
    let expected = option_env!("RF_DEFERRAL_BUILD_PYTHON_SHA256").ok_or(Error::DeferralPackage)?;
    let mut file = File::open(&python)
        .map_err(|_| Error::DeferralPackage)?
        .take(limit + 1);
    let mut hash = BlobHasher::default();
    let mut buffer = [0; 16384];
    loop {
        let count = file.read(&mut buffer).map_err(|_| Error::DeferralPackage)?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count])
            .map_err(|_| Error::DeferralPackage)?;
    }
    if file.limit() == 0 || hash.finish().0.strip_prefix("sha256:") != Some(expected) {
        return Err(Error::DeferralPackage);
    }
    Ok(python)
}

pub(super) fn bind(
    mut args: impl Iterator<Item = OsString>,
) -> Result<impl Iterator<Item = OsString>> {
    let verb = args.next().ok_or(Error::Usage)?;
    if !matches!(verb.to_str(), Some("run" | "resume" | "inspect")) {
        return Err(Error::Usage);
    }
    let site = site_packages()?;
    let package = site.join("flow_sdk");
    // Python may prefer an extension module or a same-named package directory
    // to the reviewed .py. Do not allow either alongside the exact sources.
    for entry in fs::read_dir(&package).map_err(|_| Error::DeferralPackage)? {
        let name = entry.map_err(|_| Error::DeferralPackage)?.file_name();
        if name != "_bin" && name != "__pycache__" && !PACKAGE.iter().any(|(p, _)| name == *p) {
            return Err(Error::DeferralPackage);
        }
    }
    for (name, expected) in PACKAGE {
        let path = package.join(name);
        let meta = fs::symlink_metadata(&path).map_err(|_| Error::DeferralPackage)?;
        if !meta.is_file()
            || meta.len() != expected.len() as u64
            || fs::read(path).map_err(|_| Error::DeferralPackage)? != *expected
        {
            return Err(Error::DeferralPackage);
        }
    }
    let running = verb != "inspect";
    let mut bound = vec![verb];
    if running {
        let python = interpreter(&site)?;
        // Args::parse rejects a second --python. Neither the original plan
        // nor any external argument supplies the interpreter.
        bound.extend(["--python".into(), python.into_os_string()]);
    }
    Ok(bound.into_iter().chain(args))
}

pub(super) fn worker(python: &Path, module: &str) -> Result<Command> {
    if module != MODULE {
        return Err(Error::DeferralPackage);
    }
    let mut command = Command::new(python);
    // No site hooks, CWD, user paths, or cached package code. The ordinary
    // supervisor still owns descriptors, framing, deadlines and reaping.
    command
        .args([
            "-ISB",
            "-c",
            "import importlib.util, runpy, sys\n\
             sys.pycache_prefix = '/dev/null'\n\
             spec = importlib.util.spec_from_file_location('flow_sdk', sys.argv.pop(1))\n\
             package = importlib.util.module_from_spec(spec)\n\
             sys.modules['flow_sdk'] = package\n\
             spec.loader.exec_module(package)\n\
             runpy.run_module('flow_sdk._local_deferral_worker', run_name='__main__')",
        ])
        .arg(site_packages()?.join("flow_sdk/__init__.py"))
        .env_clear()
        .stderr(Stdio::null());
    Ok(command)
}
