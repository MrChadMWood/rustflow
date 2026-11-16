//! Passive public Snapshot summary for cold, source-free writer-cut controls.
#![forbid(unsafe_code)]
use flow_model::{Error, profile};
use flow_store::Snapshot;
use std::{fs, path::Path};

fn run() -> Result<serde_json::Value, Error> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 3 {
        return Err(Error("ARGUMENTS"));
    }
    let bytes = fs::read(&args[2]).map_err(|_| Error("INPUT_IO"))?;
    let profile = profile::parse(&bytes, true)?;
    Snapshot::open(Path::new(&args[1]), &profile)?.summary()
}

fn main() {
    match run() {
        Ok(summary) => println!("{summary}"),
        Err(error) => {
            eprintln!("{}", error.0);
            std::process::exit(1);
        }
    }
}
