//! Explicit installed passive validation. Only the supplied YAML file is read.
use flow_frontends::{Admission, Failure, Limits, Mode};
use flow_model::{asset::AssetKey, identity::blob_digest};
use flow_store::native_task::local_preview::valid_preview_asset_key;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    io::{Read, Write},
    path::Path,
    process::ExitCode,
};

pub(crate) const SOURCE_BYTES: usize = 64 * 1024;
const ADMISSION: Admission = Admission {
    parser: Limits {
        bytes: SOURCE_BYTES,
        depth: 16,
        events: 32 * 1024,
        key_bytes: 1024,
        scalar_bytes: SOURCE_BYTES,
        work: 2 * 1024 * 1024,
    },
    integer_digits: 4096,
    retained_bytes: 16 * 1024 * 1024,
    nodes: 32 * 1024,
    response_bytes: 512 * 1024,
    schema_work: 2 * 1024 * 1024,
};

pub(super) fn execute(args: &[OsString]) -> ExitCode {
    match validate(args) {
        Ok(report) => ExitCode::from(if writeln!(std::io::stdout().lock(), "{report}").is_ok() {
            0
        } else {
            1
        }),
        Err(error) => {
            eprintln!("{}", error.diagnostic.as_deref().unwrap_or(error.code));
            ExitCode::from(flow_model::command::exit_code(&[flow_model::Error(
                error.code,
            )]))
        }
    }
}

fn validate(args: &[OsString]) -> Result<String, Failure> {
    let [path] = args else {
        return Err(fail("INVALID_ARGUMENTS"));
    };
    let mut bytes = Vec::new();
    flow_runtime::source::open_regular(Path::new(path))
        .map_err(|error| fail(error.0))?
        .take((SOURCE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| fail("READ_FAILED"))?;
    asset_workflow(&bytes)
}

fn fail(code: &'static str) -> Failure {
    Failure {
        code,
        diagnostic: None,
    }
}

fn asset_workflow(bytes: &[u8]) -> Result<String, Failure> {
    if bytes.len() > SOURCE_BYTES {
        return Err(fail("RESOURCE_LIMIT"));
    }
    let source = std::str::from_utf8(bytes).map_err(|_| fail("INVALID_UTF8"))?;
    flow_frontends::validate(source, Mode::AssetWorkflow, ADMISSION)
}

pub(crate) struct MaterializationSource {
    pub(crate) dag: String,
    pub(crate) task: String,
    pub(crate) key: AssetKey,
    pub(crate) asset: String,
    origins: Value,
}

pub(crate) fn materialization(bytes: &[u8]) -> Result<MaterializationSource, Failure> {
    // Merge and validate the whole authored manifest before checking what this
    // particular executable route can support. Never project away a conflict.
    let report: Value = serde_json::from_str(&asset_workflow(bytes)?)
        .map_err(|_| fail("INVALID_FRONTEND_REPORT"))?;
    let unsupported = || fail("UNSUPPORTED_ASSET_YAML_MATERIALIZATION");
    let manifest = report["manifest"].as_object().ok_or_else(unsupported)?;
    if manifest.len() != 2 {
        return Err(unsupported());
    }
    let dag = manifest["dag_id"].as_str().ok_or_else(unsupported)?;
    let [producer] = manifest["producers"]
        .as_array()
        .ok_or_else(unsupported)?
        .as_slice()
    else {
        return Err(unsupported());
    };
    let task = producer["path"].as_str().ok_or_else(unsupported)?;
    if producer.as_object().is_none_or(|fields| fields.len() != 7)
        || task.contains('/')
        || producer["module"] != "tasks"
        || producer["callable"] != task
        || producer["bindings"] != json!({})
        || producer["after"] != json!([])
        || producer["scope"]
            != json!({"name":["local"],"account_scope":"local","resource_scope":"local"})
        || producer["assets"]
            .as_object()
            .is_none_or(|assets| assets.len() != 1)
    {
        return Err(unsupported());
    }
    let key: AssetKey =
        serde_json::from_value(producer["assets"]["result"].clone()).map_err(|_| unsupported())?;
    let asset = format!("{}:{}", key.namespace, key.path.join("/"));
    if !valid_preview_asset_key(&asset) {
        return Err(unsupported());
    }
    Ok(MaterializationSource {
        dag: dag.into(),
        task: task.into(),
        key,
        asset,
        origins: report["task_origins"].clone(),
    })
}

pub(super) fn materialization_preflight(args: impl Iterator<Item = OsString>) -> ExitCode {
    if args.count() != 0 {
        return ExitCode::from(2);
    }
    let mut source = Vec::new();
    if std::io::stdin()
        .lock()
        .take((SOURCE_BYTES + 1) as u64)
        .read_to_end(&mut source)
        .is_err()
    {
        return ExitCode::from(2);
    }
    let digest = blob_digest(&source);
    let (status, written) = match materialization(&source) {
        Ok(project) => (
            0,
            writeln!(
                std::io::stdout().lock(),
                "{}",
                json!({
                    "version":1, "source_sha256":digest, "task":project.task, "asset":project.asset,
                    "task_origins":project.origins,
                })
            ),
        ),
        Err(failure) => {
            let mut report: Value = failure.diagnostic.as_deref()
                .and_then(|text| serde_json::from_str(text).ok())
                .unwrap_or_else(|| json!({
                    "execution_authorized":false,"apply_authorized":false,"error":{"code":failure.code},
                }));
            report["source_sha256"] = digest.into();
            (2, writeln!(std::io::stderr().lock(), "{report}"))
        }
    };
    ExitCode::from(if written.is_ok() { status } else { 1 })
}
