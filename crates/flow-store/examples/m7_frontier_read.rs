//! AUTHOR passive public allocation inspection, never execution or recovery.
use flow_model::{Error, profile};
use flow_store::Snapshot;
use std::{fs, path::Path};

fn run() -> Result<serde_json::Value, Error> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 5 {
        return Err(Error("ARGUMENTS"));
    }
    let bytes = fs::read(&args[2]).map_err(|_| Error("INPUT_IO"))?;
    if bytes.len() > 65536 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let p = profile::parse(&bytes, true)?;
    Snapshot::open(Path::new(&args[1]), &p)?
        .workflow_expansion_child(&args[3], &args[4])?
        .ok_or(Error("EXPANSION_CHILD_NOT_FOUND"))
}

fn main() {
    match run() {
        Ok(value) => println!("{value}"),
        Err(error) => {
            eprintln!("{}", error.0);
            std::process::exit(1);
        }
    }
}
