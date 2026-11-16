//! AUTHOR controlled native allocation witness, not Python child execution.
//! Explicit recovery consumes the original unexpired policy/segment budget.
use flow_model::{Error, json, profile};
use flow_store::{ExpansionChildRequest, Snapshot, Store};
use serde_json::{Value, json as object};
use std::{fs::File, io::Read, path::Path};

fn read(path: &str, cap: usize) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(|_| Error("INPUT_IO"))?
        .take(cap as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("INPUT_IO"))?;
    if bytes.len() > cap {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(bytes)
}

fn run() -> Result<Value, Error> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 4 {
        return Err(Error("ARGUMENTS"));
    }
    let p = profile::parse(&read(&args[2], 65536)?, true)?;
    let input = json::parse(&read(&args[3], p.limits.bytes)?, p.limits)?;
    let text = |name: &str| input[name].as_str().ok_or(Error("ARGUMENTS"));
    let path = Path::new(&args[1]);
    let mut store = Store::recover_workflow_execution(path, &p, &input["command"])?;
    eprintln!("AUTHOR_EXPLICIT_RECOVERY_ACQUIRED");
    let allocation = store.allocate_workflow_expansion_child(
        &store.stamp(),
        ExpansionChildRequest {
            workflow_id: input["command"]["command_id"]
                .as_str()
                .ok_or(Error("ARGUMENTS"))?,
            seal_intent: text("seal_intent")?,
            template_path: "work",
            ordinal: 0,
            command_id: "command:r128:11110000111100001111000011110000",
        },
    )?;
    eprintln!("AUTHOR_ALLOCATION_COMMITTED");
    drop(store);
    let cold = Snapshot::open(path, &p)?
        .workflow_expansion_seal(text("seal_intent")?)?
        .ok_or(Error("CORRUPT_STORE"))?;
    Ok(
        object!({"scope":"AUTHOR_NATIVE_ALLOCATION_NOT_CHILD_EXECUTION", "allocation":allocation, "cold_seal":cold}),
    )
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
