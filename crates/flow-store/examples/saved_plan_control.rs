//! Development controls using public native APIs; no injected authority.
#![forbid(unsafe_code)]
use flow_model::{Error, json, profile};
use flow_store::{BlobDeletion, DeletionPreview, Store};
use serde_json::{Value, json as object};
use std::{io::Read, path::Path};

fn read(path: &str) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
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
    if args.len() != 5 {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&read(&args[3])?, true)?;
    let input = json::parse(&read(&args[4])?, profile.limits)?;
    let workspace = Path::new(&args[2]);
    if args[1] == "pending-delete" {
        let preview: DeletionPreview =
            serde_json::from_value(input.clone()).map_err(|_| Error("ARGUMENTS"))?;
        let deletion = BlobDeletion::confirm(
            workspace,
            &profile,
            &preview,
            input["confirmation"].as_str().ok_or(Error("ARGUMENTS"))?,
        )?;
        drop(deletion); // Deliberately leave the native intent outstanding, without unlink.
        return Ok(object!({"state":"NATIVE_DELETION_PENDING"}));
    }
    if args[1] == "save" {
        let mut store = Store::open(workspace, &profile)?;
        return store.save_workflow_plan(
            input["save_intent"].as_str().ok_or(Error("ARGUMENTS"))?,
            &input["command"],
            input["run_id"].as_str().ok_or(Error("ARGUMENTS"))?,
            &input["task_commands"],
        );
    }
    Err(Error("ARGUMENTS"))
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
