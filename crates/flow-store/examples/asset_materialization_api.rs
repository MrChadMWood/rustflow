//! Direct Rust API witness: exact existing task output, never execution authority.
use flow_model::{Error, command, json, profile, value};
use serde_json::{Value, json as object};
use std::{fs::File, io::Read, path::Path};

fn read(path: &Path, cap: usize) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(|_| Error("READ_FAILED"))?
        .take(cap as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("READ_FAILED"))?;
    if bytes.len() > cap {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(bytes)
}

fn run() -> Result<Value, Error> {
    let args = std::env::args_os().skip(1).collect::<Vec<_>>();
    if args.len() != 4 {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let profile = profile::parse(&read(Path::new(&args[0]), 65536)?, true)?;
    let input = json::parse(
        &read(Path::new(&args[3]), profile.limits.bytes)?,
        profile.limits,
    )?;
    value::exact_fields(
        input
            .as_object()
            .ok_or(Error("INVALID_MATERIALIZATION_REQUEST"))?,
        &["asset_binding_id", "producer_command_id", "metadata"],
    )?;
    let intent = args[2].to_str().ok_or(Error("INVALID_INTENT"))?;
    let mut store = flow_store::Store::open(Path::new(&args[1]), &profile)?;
    let owner = store.stamp();
    store.record_asset_materialization(
        &owner,
        intent,
        input["asset_binding_id"]
            .as_str()
            .ok_or(Error("INVALID_MATERIALIZATION_REQUEST"))?,
        input["producer_command_id"]
            .as_str()
            .ok_or(Error("INVALID_MATERIALIZATION_REQUEST"))?,
        &input["metadata"],
    )
}

fn main() -> std::process::ExitCode {
    let (data, code) = match run() {
        Ok(data) => (object!({"data":data}), 0),
        Err(error) => (
            object!({"error":{"code":error.0}}),
            command::category(error).1,
        ),
    };
    println!("{data}");
    std::process::ExitCode::from(code)
}
