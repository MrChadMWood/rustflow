//! Stop a genuine declared-V1 workflow after complete metadata and before children.
use flow_model::{Error, json, profile};
use flow_runtime::python::PythonWorkflow;
use std::{fs::File, io::Read, path::Path};
fn read(path: &str, cap: usize) -> Result<Vec<u8>, Error> {
    let mut b = Vec::new();
    File::open(path)
        .map_err(|_| Error("INPUT_IO"))?
        .take(cap as u64 + 1)
        .read_to_end(&mut b)
        .map_err(|_| Error("INPUT_IO"))?;
    if b.len() > cap {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(b)
}
fn run() -> Result<serde_json::Value, Error> {
    let a: Vec<_> = std::env::args().collect();
    if a.len() != 4 {
        return Err(Error("ARGUMENTS"));
    }
    let p = profile::parse(&read(&a[2], 65536)?, true)?;
    let input = json::parse(&read(&a[3], p.limits.bytes)?, p.limits)?;
    let mut store = flow_store::Store::open(Path::new(&a[1]), &p)?;
    let exe = std::env::current_exe().map_err(|_| Error("INPUT_IO"))?;
    let mut workflow = PythonWorkflow::prepare(
        &mut store,
        &p,
        &input["command"],
        Path::new(input["interpreter"].as_str().ok_or(Error("ARGUMENTS"))?),
        &exe,
    )?;
    let producer = workflow.step()?.ok_or(Error("NO_PRODUCER"))?;
    drop(workflow);
    let complete = store.activate_declared_keyed_expansions(
        input["command"]["command_id"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?,
    )?;
    Ok(serde_json::json!({"metadata_complete":complete,"producer":producer}))
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("__native_gate") {
        std::process::exit(flow_runtime::supervisor::gate_entry().unwrap_or(125));
    }
    match run() {
        Ok(v) => println!("{v}"),
        Err(e) => {
            eprintln!("{}", e.0);
            std::process::exit(1);
        }
    }
}
