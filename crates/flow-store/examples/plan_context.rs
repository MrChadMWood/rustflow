//! Development-only passive context inspector; no plan admission or execution.
#![forbid(unsafe_code)]
use flow_model::{Error, json, plan_request, profile, value::exact_fields};
use flow_store::{Snapshot, Store};
use serde_json::{Value, json as object};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};

fn read(path: &str, maximum: usize) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(|_| Error("INPUT_IO"))?
        .take(maximum.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))? as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("INPUT_IO"))?;
    if bytes.len() > maximum {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(bytes)
}

fn run() -> Result<Value, Error> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 5
        || ![
            "inspect",
            "hold-snapshot",
            "register-definition",
            "register-request",
            "register-request-stale",
            "register-request-drop-ack",
            "owner-review",
            "hold-before-owner-review",
        ]
        .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&read(&args[3], 65536)?, true)?;
    let input = json::parse(&read(&args[4], 65536)?, profile.limits)?;
    if [
        "register-request",
        "register-request-stale",
        "register-request-drop-ack",
    ]
    .contains(&args[1].as_str())
    {
        plan_request::validate(&input, profile.limits)?;
        let mut store = Store::open(Path::new(&args[2]), &profile)?;
        let mut expected = store.stamp();
        if args[1] == "register-request-stale" {
            expected.generation -= 1;
        }
        let receipt = store.register_plan_request(&expected, &input)?;
        if args[1] == "register-request-drop-ack" {
            println!("{}", object!({"state":"REQUEST_BOUND"}));
            await_release()?;
        }
        return Ok(receipt);
    }
    if args[1] == "register-definition" {
        exact_fields(
            input.as_object().ok_or(Error("ARGUMENTS"))?,
            &["record", "intent_id"],
        )?;
        let mut store = Store::open(Path::new(&args[2]), &profile)?;
        return store.register_definition(
            &store.stamp(),
            input["intent_id"].as_str().ok_or(Error("ARGUMENTS"))?,
            &input["record"],
        );
    }
    exact_fields(
        input.as_object().ok_or(Error("ARGUMENTS"))?,
        &["plan", "selection"],
    )?;
    exact_fields(
        input["selection"].as_object().ok_or(Error("ARGUMENTS"))?,
        &["interpreter_identity", "interpreter_digest", "abi"],
    )?;
    let text = |field: &str| input["selection"][field].as_str().ok_or(Error("ARGUMENTS"));
    if ["owner-review", "hold-before-owner-review"].contains(&args[1].as_str()) {
        let store = Store::open(Path::new(&args[2]), &profile)?;
        let expected = store.stamp();
        if args[1] == "hold-before-owner-review" {
            println!(
                "{}",
                object!({"owner_generation":expected.generation.to_string()})
            );
            await_release()?;
        }
        return store.review_plan_admission(
            &expected,
            &input["plan"],
            text("interpreter_identity")?,
            text("interpreter_digest")?,
            text("abi")?,
        );
    }
    let snapshot = Snapshot::open(Path::new(&args[2]), &profile)?;
    if args[1] == "hold-snapshot" {
        println!("{}", object!({"read_cut":snapshot.summary()?["read_cut"]}));
        await_release()?;
    }
    snapshot.inspect_plan_context(
        &input["plan"],
        text("interpreter_identity")?,
        text("interpreter_digest")?,
        text("abi")?,
    )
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
