//! Real bootstrap negotiation driver, not a task/workflow execution interface.
#![forbid(unsafe_code)]
use flow_model::{Error, identity, json, profile, value::exact_fields, worker::Binding};
use flow_runtime::{
    python_worker::{self, BootstrapSession},
    supervisor::{self, GatedChild},
};
use flow_store::Store;
use serde_json::json as object;
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};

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

fn event(domain: &str) -> Result<String, Error> {
    let mut nonce = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut nonce))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    Ok(format!("{domain}:r128:{}", identity::hex(&nonce)))
}

fn pause(state: &str, gate: &GatedChild) -> Result<(), Error> {
    println!(
        "{}",
        object!({"state":state,"process":gate.process(),"launcher_pid":gate.launcher_pid()})
    );
    std::io::stdout().flush().map_err(|_| Error("CONTROL_IO"))?;
    let mut release = [0; 8];
    std::io::stdin()
        .read_exact(&mut release)
        .map_err(|_| Error("CONTROL_IO"))?;
    if &release != b"release\n" {
        return Err(Error("CONTROL_IO"));
    }
    Ok(())
}

fn run(args: &[String]) -> Result<(), Error> {
    if args.len() != 5 || !["run", "before-permission", "after-accept"].contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&read(&args[3], 65536)?, true)?;
    let inputs = json::parse(&read(&args[4], 16384)?, profile.limits)?;
    exact_fields(
        inputs.as_object().ok_or(Error("ARGUMENTS"))?,
        &["interpreter", "cwd"],
    )?;
    let mut store = Store::open(Path::new(&args[2]), &profile)?;
    let stamp = store.stamp();
    let binding = Binding {
        channel_id: event("channel")?,
        incarnation: stamp.incarnation,
        owner_generation: u64::try_from(stamp.generation).map_err(|_| Error("STALE_OWNER"))?,
        run_id: event("run")?,
        attempt_id: event("attempt")?,
        segment_id: event("segment")?,
        task_path: "bootstrap/probe".into(),
    };
    let request = python_worker::request(
        Path::new(inputs["interpreter"].as_str().ok_or(Error("ARGUMENTS"))?),
        Path::new(inputs["cwd"].as_str().ok_or(Error("ARGUMENTS"))?),
        &binding,
        &profile,
    )?;
    let launch = store.begin_launch(&event("command")?, &request)?;
    let mut gate = GatedChild::spawn(
        &std::env::current_exe().map_err(|_| Error("EXECUTABLE_IO"))?,
        &launch,
        &request,
        &profile,
    )?;
    store.register_launch(&launch, gate.process())?;
    if args[1] == "before-permission" {
        pause("REGISTERED", &gate)?;
    }
    gate.release(store.permit_launch(&launch)?)?;
    let session = BootstrapSession::negotiate(&mut gate, &profile)?;
    let build = session.build_id().to_owned();
    if args[1] == "after-accept" {
        pause("ACCEPT_SENT", &gate)?;
    }
    session.shutdown(&mut gate)?;
    let mut result = gate.wait()?.commit(&mut store, &launch)?;
    result["bootstrap_build_id"] = build.into();
    println!("{result}");
    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("__native_gate") {
        std::process::exit(supervisor::gate_entry().unwrap_or(125));
    }
    if let Err(error) = run(&args) {
        eprintln!("{}", error.0);
        std::process::exit(1);
    }
}
