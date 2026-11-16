//! Finite candidate policy registration fixture; no worker execution.
#![forbid(unsafe_code)]
use flow_model::{Error, capture_policy, execution_policy, json, profile, value::exact_fields};
use flow_store::{Snapshot, Store};
use serde_json::{Value, json as object};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};
fn read(path: &str) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(|_| Error("INPUT_IO"))?
        .take(65537)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("INPUT_IO"))?;
    if bytes.len() > 65536 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(bytes)
}
fn run() -> Result<Value, Error> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 6
        || ![
            "describe",
            "describe-capture",
            "register",
            "register-capture",
            "register-stale",
            "register-drop-ack",
            "inspect",
            "hold-inspect",
        ]
        .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&read(&args[3])?, true)?;
    if args[1] == "describe" {
        return execution_policy::record(&profile);
    }
    if args[1] == "describe-capture" {
        return capture_policy::record(&profile);
    }
    let input = json::parse(&read(&args[5])?, profile.limits)?;
    if ["inspect", "hold-inspect"].contains(&args[1].as_str()) {
        exact_fields(
            input.as_object().ok_or(Error("ARGUMENTS"))?,
            &["policy_id", "role"],
        )?;
        let snapshot = Snapshot::open(Path::new(&args[2]), &profile)?;
        if args[1] == "hold-inspect" {
            println!("{}", object!({"read_cut":snapshot.summary()?["read_cut"]}));
            await_release()?;
        }
        return snapshot.inspect_policy(
            input["policy_id"].as_str().ok_or(Error("ARGUMENTS"))?,
            input["role"].as_str().ok_or(Error("ARGUMENTS"))?,
        );
    }
    let mut store = Store::open(Path::new(&args[2]), &profile)?;
    let mut expected = store.stamp();
    if args[1] == "register-stale" {
        expected.generation -= 1;
    }
    let receipt = if args[1] == "register-capture" {
        store.register_source_capture_policy(&expected, &args[4], &input)?
    } else {
        store.register_task_execution_policy(&expected, &args[4], &input)?
    };
    if args[1] == "register-drop-ack" {
        println!("{}", object!({"state":"POLICY_COMMITTED"}));
        await_release()?;
    }
    Ok(receipt)
}

fn await_release() -> Result<(), Error> {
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
fn main() {
    match run() {
        Ok(value) => println!("{value}"),
        Err(error) => {
            eprintln!("{}", error.0);
            std::process::exit(1)
        }
    }
}
