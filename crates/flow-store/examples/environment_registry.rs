//! Real store-boundary fixture; does not capture or qualify an execution environment.
#![forbid(unsafe_code)]
use flow_model::{Error, json, profile, value::exact_fields};
use flow_store::Store;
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
    if args.len() != 6
        || ![
            "register",
            "register-stale",
            "register-drop-ack",
            "resolve",
            "resolve-open",
        ]
        .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&read(&args[3], 65536)?, true)?;
    let value = json::parse(&read(&args[5], profile.limits.bytes)?, profile.limits)?;
    let mut store = Store::open(Path::new(&args[2]), &profile)?;
    if args[1] == "resolve-open" {
        // Test-owned SQL damage is installed only after ordinary fenced opening.
        // This handshake does not bypass preflight or grant a production API.
        println!("{}", object!({"ready":"ENVIRONMENT_STORE_OPEN"}));
        std::io::stdout().flush().map_err(|_| Error("CONTROL_IO"))?;
        let mut release = [0; 8];
        std::io::stdin()
            .read_exact(&mut release)
            .map_err(|_| Error("CONTROL_IO"))?;
        if &release != b"release\n" {
            return Err(Error("CONTROL_IO"));
        }
    }
    if args[1] == "resolve" || args[1] == "resolve-open" {
        exact_fields(
            value.as_object().ok_or(Error("ARGUMENTS"))?,
            &[
                "environment_id",
                "interpreter_identity",
                "interpreter_digest",
                "abi",
            ],
        )?;
        let text = |name: &str| value[name].as_str().ok_or(Error("ARGUMENTS"));
        return store.resolve_environment(
            text("environment_id")?,
            text("interpreter_identity")?,
            text("interpreter_digest")?,
            text("abi")?,
        );
    }
    let mut expected = store.stamp();
    if args[1] == "register-stale" {
        expected.generation -= 1;
    }
    let receipt = store.register_environment(&expected, &args[4], &value)?;
    if args[1] == "register-drop-ack" {
        println!("{}", object!({"ready":"ENVIRONMENT_COMMITTED"}));
        std::io::stdout().flush().map_err(|_| Error("CONTROL_IO"))?;
        let mut release = [0; 8];
        std::io::stdin()
            .read_exact(&mut release)
            .map_err(|_| Error("CONTROL_IO"))?;
        if &release != b"release\n" {
            return Err(Error("CONTROL_IO"));
        }
    }
    Ok(receipt)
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
