//! Direct public-store qualification driver. Pauses belong to the harness, not
//! the engine; SQLite fault injection is performed by the disposable test owner.
use flow_model::{Error, command, profile};
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    path::Path,
};

fn pause(state: &str) -> Result<(), Error> {
    println!("{}", json!({"state":state}));
    io::stdout().flush().map_err(|_| Error("WRITE_FAILED"))?;
    let mut line = String::new();
    io::stdin()
        .read_line(&mut line)
        .map_err(|_| Error("READ_FAILED"))?;
    if line != "release\n" {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    Ok(())
}

fn run() -> Result<Value, Error> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() != 5 {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let bytes = std::fs::read(&args[1]).map_err(|_| Error("READ_FAILED"))?;
    let p = profile::parse(&bytes, true)?;
    let mut store = flow_store::Store::open(Path::new(&args[2]), &p)?;
    let mut stamp = store.stamp();
    match args[0].as_str() {
        "accept" | "after-commit" => {}
        "before-accept" => pause("OWNER_HELD")?,
        "stale-stamp" => stamp.generation -= 1,
        _ => return Err(Error("INVALID_ARGUMENTS")),
    }
    let result = store.accept_publication(&stamp, &args[3], &args[4])?;
    if args[0] == "after-commit" {
        pause("COMMITTED_WITHOUT_ACK")?;
    }
    Ok(result)
}

fn main() -> std::process::ExitCode {
    let (body, code) = match run() {
        Ok(data) => (json!({"data":data}), 0),
        Err(error) => (
            json!({"error":{"code":error.0}}),
            command::category(error).1,
        ),
    };
    println!("{body}");
    std::process::ExitCode::from(code)
}
