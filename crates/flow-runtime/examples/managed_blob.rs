//! Real gated writer and passive orphan-blob inspection. Not a workflow/output
//! success interface: no ResultRef, output fact or publication is created here.
#![forbid(unsafe_code)]
use flow_model::{Error, json, profile, value::exact_fields};
use flow_runtime::supervisor::{self, GatedChild};
use flow_store::{Snapshot, Store};
use serde_json::{Value, json as object};
use std::{
    io::{Read, Write},
    path::Path,
};

fn input(path: &str, cap: usize) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .map_err(|_| Error("INPUT_IO"))?
        .take((cap + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("INPUT_IO"))?;
    if bytes.len() > cap {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(bytes)
}
fn run(args: &[String]) -> Result<Value, Error> {
    if args.len() != 5 {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&input(&args[3], 65536)?, true)?;
    let value = json::parse(&input(&args[4], 16384)?, profile.limits)?;
    if args[1] == "inspect" || args[1] == "inspect-expired" {
        exact_fields(value.as_object().ok_or(Error("ARGUMENTS"))?, &["digest"])?;
        let snapshot = Snapshot::open(Path::new(&args[2]), &profile)?;
        if args[1] == "inspect-expired" {
            let wait = u64::try_from(profile.limit("reader_lifetime_ms")?)
                .ok()
                .and_then(|value| value.checked_add(1))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            std::thread::sleep(std::time::Duration::from_millis(wait));
        }
        return snapshot
            .inspect_unreferenced_blob(value["digest"].as_str().ok_or(Error("ARGUMENTS"))?);
    }
    if ![
        "run",
        "before-install",
        "before-exit",
        "validate-stable",
        "validate-mutate",
    ]
    .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    exact_fields(
        value.as_object().ok_or(Error("ARGUMENTS"))?,
        &[
            "interpreter",
            "producer",
            "size_bytes",
            "mode",
            "expected_digest",
            "intent_id",
        ],
    )?;
    let text = |key: &str| value[key].as_str().ok_or(Error("ARGUMENTS"));
    let mut store = Store::open(Path::new(&args[2]), &profile)?;
    let stage_path = store.artifact_staging_path()?;
    let request = object!({"argv":[text("interpreter")?,"-I","-S",text("producer")?,stage_path,text("size_bytes")?,text("mode")?],
        "cwd":std::path::absolute(&args[2]).map_err(|_|Error("ARGUMENTS"))?,"environment":{}});
    let launch = store.begin_launch(text("intent_id")?, &request)?;
    let stage = store.begin_artifact_stage(&launch)?;
    let stage = store.register_artifact_stage(stage, &launch)?;
    let mut gate = GatedChild::spawn(
        &std::env::current_exe().map_err(|_| Error("EXECUTABLE_IO"))?,
        &launch,
        &request,
        &profile,
    )?;
    store.register_launch(&launch, gate.process())?;
    gate.release(store.permit_launch(&launch)?)?;
    if args[1] == "before-exit" {
        let rejected = store
            .install_unreferenced_blob(stage, &launch, text("expected_digest")?)
            .err()
            .ok_or(Error("EARLY_INSTALL_ACCEPTED"))?;
        let stopped = gate.stop();
        if !stopped.quiescent() {
            return Err(Error("SHUTDOWN_UNRESOLVED"));
        }
        return Ok(
            object!({"early_install_error":rejected.0,"cleanup":stopped.as_json(),"output_commit":"NOT_COMMITTED"}),
        );
    }
    let process = gate.process().clone();
    let observed = gate.wait()?;
    if args[1].starts_with("validate-") {
        observed.commit(&mut store, &launch)?;
        let blob = store.install_validated_computed_blob(stage, &launch, |file, _, _| {
            // Read before the injected same-inode mutation: the installation
            // stability interval must include validation, not start after it.
            let mut byte = [0; 1];
            file.read_exact(&mut byte).map_err(|_| Error("INPUT_IO"))?;
            if args[1] == "validate-mutate" {
                file.write_all(b"changed").map_err(|_| Error("INPUT_IO"))?;
            }
            Ok(())
        })?;
        return Ok(blob.report());
    }
    if args[1] == "before-install" {
        println!(
            "{}",
            object!({"state":"WRITER_EXIT_OBSERVED","process":process,"stage":stage_path})
        );
        std::io::stdout().flush().map_err(|_| Error("CONTROL_IO"))?;
        let mut release = [0; 8];
        std::io::stdin()
            .read_exact(&mut release)
            .map_err(|_| Error("CONTROL_IO"))?;
        if &release != b"release\n" {
            return Err(Error("CONTROL_IO"));
        }
    }
    observed.install_unreferenced_blob(&mut store, &launch, stage, text("expected_digest")?)
}
fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("__native_gate") {
        std::process::exit(supervisor::gate_entry().unwrap_or(125));
    }
    match run(&args) {
        Ok(value) => println!("{value}"),
        Err(error) => {
            eprintln!("{}", error.0);
            std::process::exit(1)
        }
    }
}
