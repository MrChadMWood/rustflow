//! Fixture-only explicit compile-trust action. Never executes approved source.
#![forbid(unsafe_code)]
use flow_model::{Error, json, profile, value::exact_fields};
use flow_store::Store;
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
fn pause(state: &str, id: &Value) -> Result<(), Error> {
    println!("{}", object!({"state":state,"approval_id":id}));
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
            "approve",
            "approve-check",
            "check",
            "after-approval",
            "hold-token",
        ]
        .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&read(&args[3])?, true)?;
    let input = json::parse(&read(&args[5])?, profile.limits)?;
    let mut store = Store::open(Path::new(&args[2]), &profile)?;
    if args[1] == "check" {
        exact_fields(
            input.as_object().ok_or(Error("ARGUMENTS"))?,
            &["approval_id", "scope"],
        )?;
        store
            .compile_authorization(
                input["approval_id"].as_str().ok_or(Error("ARGUMENTS"))?,
                &input["scope"],
            )?
            .authorize(&input["scope"])?;
        return Ok(object!({"checked_within_owner":true}));
    }
    let scope = if args[1] == "approve-check" {
        exact_fields(
            input.as_object().ok_or(Error("ARGUMENTS"))?,
            &["scope", "check_scope"],
        )?;
        &input["scope"]
    } else {
        &input
    };
    let mut result = store.approve_trusted_compile(&store.stamp(), &args[4], scope)?;
    if args[1] == "approve" {
        return Ok(result);
    }
    if args[1] == "after-approval" {
        pause("COMPILE_APPROVAL_RECORDED", &result["record"]["record_id"])?;
    }
    let authorization = store.compile_authorization(
        result["record"]["record_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        scope,
    )?;
    if args[1] == "hold-token" {
        pause("COMPILE_AUTHORIZATION_HELD", &result["record"]["record_id"])?;
    }
    authorization.authorize(if args[1] == "approve-check" {
        &input["check_scope"]
    } else {
        scope
    })?;
    result["checked_within_owner"] = true.into();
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
