//! Passive native witness for the CLI repair-evidence output boundary.
#![forbid(unsafe_code)]
use flow_model::{Error, profile};
use flow_store::Snapshot;
use std::{fs, path::Path};

fn run() -> Result<serde_json::Value, Error> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 4 {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&fs::read(&args[2]).map_err(|_| Error("INPUT_IO"))?, true)?;
    let request: serde_json::Value =
        serde_json::from_slice(&fs::read(&args[3]).map_err(|_| Error("INPUT_IO"))?)
            .map_err(|_| Error("INVALID_RECORD"))?;
    let index = request["member_index"]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .ok_or(Error("INVALID_RECORD"))?;
    Snapshot::open(Path::new(&args[1]), &profile)?
        .repair_member_evidence(&request["coverage"], index)
}

fn main() {
    match run() {
        Ok(data) => println!("{data}"),
        Err(error) => {
            eprintln!("{}", error.0);
            std::process::exit(1);
        }
    }
}
