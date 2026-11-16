//! Test-owned public boundary witness; no SQL or authority fabrication.
use flow_model::{Error, identity, json, keyed_expansions::GenerationPlan, profile, workflow};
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
    if args.len() != 5 || !["validate", "register"].contains(&args[1].as_str()) {
        return Err(Error("ARGUMENTS"));
    }
    let p = profile::parse(&read(&args[3], 65536)?, true)?;
    let payload = json::parse(&read(&args[4], p.limits.bytes)?, p.limits)?;
    let definition = object!({"schema_version":1,"record_type":"definition","record_id":identity::content_id("definition",&payload,p.limits)?,"payload":payload});
    workflow::validate_definition(&definition, &p)?;
    let mut output = object!({"portable_model_valid":true,"definition":definition});
    if definition["payload"]["keyed_expansions"]["format_version"] == 2 {
        let paths: Vec<_> = definition["payload"]["tasks"]
            .as_array()
            .ok_or(Error("ARGUMENTS"))?
            .iter()
            .map(|t| t["path"].as_str().ok_or(Error("ARGUMENTS")))
            .collect::<Result<_, _>>()?;
        let plan = GenerationPlan::new_with_meter(&definition, &p, &paths, &mut |_| Ok(()))?;
        output["portable_cohorts"] = plan
            .cohorts()
            .iter()
            .map(|c| object!({"index":c.index(),"templates":c.templates()}))
            .collect();
    }
    if args[1] == "register" {
        let mut store = flow_store::Store::open(Path::new(&args[2]), &p)?;
        let intent = format!("command:r128:{}", "f0".repeat(16));
        assert!(identity::is_event_id("command", &intent));
        let result = store.register_definition(&store.stamp(), &intent, &definition);
        output["store_error"] = result.err().map(|e| object!(e.0)).unwrap_or(Value::Null);
    }
    Ok(output)
}
fn main() {
    match run() {
        Ok(v) => println!("{v}"),
        Err(e) => {
            eprintln!("{}", e.0);
            std::process::exit(1);
        }
    }
}
