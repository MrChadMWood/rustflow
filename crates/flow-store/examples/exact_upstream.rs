//! Private, source-built historical read over an existing SQLite workspace.
#![forbid(unsafe_code)]

use flow_model::{Error, profile};
use flow_store::Snapshot;
use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
    process::ExitCode,
};

fn run() -> Result<serde_json::Value, Error> {
    let mut args = std::env::args_os().skip(1);
    let workspace = args.next().ok_or(Error("INVALID_ARGUMENTS"))?;
    let profile_path = args.next().ok_or(Error("INVALID_ARGUMENTS"))?;
    let coordinate = args.next().ok_or(Error("INVALID_ARGUMENTS"))?;
    let acceptance = args.next().ok_or(Error("INVALID_ARGUMENTS"))?;
    if args.next().is_some() {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let coordinate = coordinate.to_str().ok_or(Error("PUBLICATION_SELECTOR"))?;
    let acceptance = acceptance.to_str().ok_or(Error("PUBLICATION_SELECTOR"))?;
    let mut bytes = Vec::new();
    File::open(profile_path)
        .map_err(|_| Error("READ_FAILED"))?
        .take(65536 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("READ_FAILED"))?;
    let profile = profile::parse(&bytes, true)?;
    Snapshot::open(Path::new(&workspace), &profile)?.exact_accepted_upstream(coordinate, acceptance)
}

fn main() -> ExitCode {
    let result = run().and_then(|data| {
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "{data}")
            .and_then(|()| stdout.flush())
            .map_err(|_| Error("WRITE_FAILED"))
    });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{}", error.0);
            ExitCode::FAILURE
        }
    }
}
