//! Internal source-data fixture. It never imports or executes captured text.
#![forbid(unsafe_code)]
use flow_model::{Error, json, profile, source::CapturedSource, value::exact_fields};
use flow_store::{Snapshot, Store};
use serde_json::{Value, json as object};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};

fn read(path: &str, maximum: usize) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    let file: File = rustix::fs::open(
        path,
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::NONBLOCK
            | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )
    .map_err(|_| Error("SOURCE_INPUT_IO"))?
    .into();
    if !file
        .metadata()
        .map_err(|_| Error("SOURCE_INPUT_IO"))?
        .is_file()
    {
        return Err(Error("SOURCE_INPUT_IO"));
    }
    file.take(maximum.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))? as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("SOURCE_INPUT_IO"))?;
    if bytes.len() > maximum {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(bytes)
}
fn pause(state: &str) -> Result<(), Error> {
    println!("{}", object!({"state":state}));
    std::io::stdout().flush().map_err(|_| Error("CONTROL_IO"))?;
    let mut release = [0; 8];
    std::io::stdin()
        .read_exact(&mut release)
        .map_err(|_| Error("CONTROL_IO"))?;
    if &release != b"release\n" {
        return Err(Error("CONTROL_IO"));
    }
    Ok(())
}
fn run() -> Result<Value, Error> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 6
        || ![
            "capture",
            "after-buffer",
            "after-intent",
            "after-install",
            "after-commit",
            "commit-before-install",
            "register-map",
            "inspect-map",
        ]
        .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&read(&args[3], 65536)?, true)?;
    let input = json::parse(&read(&args[5], 65536)?, profile.limits)?;
    if args[1] == "inspect-map" {
        exact_fields(
            input.as_object().ok_or(Error("ARGUMENTS"))?,
            &["source_map_id", "definition_id"],
        )?;
        return Snapshot::open(Path::new(&args[2]), &profile)?.inspect_source_map(
            input["source_map_id"].as_str().ok_or(Error("ARGUMENTS"))?,
            input["definition_id"].as_str().ok_or(Error("ARGUMENTS"))?,
        );
    }
    if args[1] == "register-map" {
        exact_fields(input.as_object().ok_or(Error("ARGUMENTS"))?, &["record"])?;
        let mut store = Store::open(Path::new(&args[2]), &profile)?;
        return store.register_source_map(&store.stamp(), &args[4], &input["record"]);
    }
    exact_fields(
        input.as_object().ok_or(Error("ARGUMENTS"))?,
        &["source_path", "language", "capture_policy_id"],
    )?;
    let raw = read(
        input["source_path"].as_str().ok_or(Error("ARGUMENTS"))?,
        flow_store::source_capture_budget(&profile)?,
    )?;
    let capture = CapturedSource::capture(
        &raw,
        input["language"].as_str().ok_or(Error("ARGUMENTS"))?,
        input["capture_policy_id"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?,
        profile.limits,
        flow_store::source_capture_budget(&profile)?,
    )?;
    if args[1] == "after-buffer" {
        pause("BUFFER_CAPTURED")?;
    }
    let mut store = Store::open(Path::new(&args[2]), &profile)?;
    let mut prepared = store.prepare_source_capture(&store.stamp(), &args[4], capture)?;
    if args[1] == "after-intent" {
        pause("SOURCE_INTENDED")?;
    }
    if args[1] == "commit-before-install" {
        return prepared.commit();
    }
    prepared.install()?;
    if args[1] == "after-install" {
        pause("SOURCE_INSTALLED")?;
    }
    let result = prepared.commit()?;
    if args[1] == "after-commit" {
        pause("SOURCE_COMMITTED")?;
    }
    Ok(result)
}
fn main() {
    match run() {
        Ok(value) => println!("{value}"),
        Err(error) => {
            eprintln!("{}", error.0);
            std::process::exit(1)
        }
    }
}
