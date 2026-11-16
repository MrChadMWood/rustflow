//! Candidate boundary driver, not the workflow CLI or a release qualification.
#![forbid(unsafe_code)]
use flow_model::{Error, json, profile};
use flow_runtime::supervisor::{self, GatedChild};
use flow_store::Store;
use serde_json::json as object;
use std::{
    io::{Read, Write},
    path::Path,
    time::Duration,
};

fn pause(state: &str, gate: &GatedChild) -> Result<(), Error> {
    println!(
        "{}",
        object!({"state":state, "process":gate.process(), "launcher_pid":gate.launcher_pid()})
    );
    await_release()
}

fn terminal_pause(state: &str) -> Result<(), Error> {
    println!("{}", object!({"state":state}));
    await_release()
}

fn await_release() -> Result<(), Error> {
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
    if args.get(1).map(String::as_str) == Some("observe-death") {
        let value = serde_json::from_str(args.get(2).ok_or(Error("ARGUMENTS"))?)
            .map_err(|_| Error("ARGUMENTS"))?;
        return supervisor::observe_death(&value, Duration::from_secs(2));
    }
    if args.len() != 5 {
        return Err(Error("ARGUMENTS"));
    }
    if ![
        "before-registration",
        "before-permission",
        "before-release",
        "after-release",
        "before-terminal-commit",
        "after-terminal-commit",
        "grant-too-early",
        "run",
        "receipt-open",
        "stop-registered",
    ]
    .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(
        &std::fs::read(&args[3]).map_err(|_| Error("PROFILE_IO"))?,
        true,
    )?;
    let mut raw = Vec::new();
    std::fs::File::open(&args[4])
        .map_err(|_| Error("REQUEST_IO"))?
        .take(16385)
        .read_to_end(&mut raw)
        .map_err(|_| Error("REQUEST_IO"))?;
    let request = json::parse(&raw, profile.limits)?;
    supervisor::validate_request(&request)?;
    let mut store = Store::open(Path::new(&args[2]), &profile)?;
    let intent = "command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    if args[1] == "receipt-open" {
        // Owned fixture handshake: authenticate/open pristine history first,
        // then exercise the ordinary getter after test-only SQL mutation.
        terminal_pause("RECEIPT_STORE_OPEN")?;
    }
    if let Some(receipt) = store.launch_receipt(intent, &request)? {
        let observed = &receipt["observed_exit"];
        println!(
            "{}",
            object!({"exit_code":observed["exit_code"],"signal":observed["signal"],
            "process":observed["process"],"quiescent":true,"receipt":receipt,"replayed":true,"log_hex":null})
        );
        return Ok(());
    }
    if args[1] == "receipt-open" {
        return Err(Error("EXPECTED_TERMINAL_RECEIPT"));
    }
    let launch = store.begin_launch(intent, &request)?;
    if args[1] == "grant-too-early" {
        let error = store
            .permit_launch(&launch)
            .err()
            .ok_or(Error("UNEXPECTED_PERMISSION"))?;
        println!("{}", object!({"rejected":error.0}));
        return Ok(());
    }
    let mut gate = GatedChild::spawn(
        &std::env::current_exe().map_err(|_| Error("EXECUTABLE_IO"))?,
        &launch,
        &request,
        &profile,
    )?;
    if args[1] == "before-registration" {
        pause("SPAWNED", &gate)?;
    }
    store.register_launch(&launch, gate.process())?;
    if args[1] == "stop-registered" {
        pause("REGISTERED", &gate)?;
        let report = gate.stop();
        if !report.quiescent() {
            return Err(Error("SHUTDOWN_UNRESOLVED"));
        }
        println!("{}", report.as_json());
        return Ok(());
    }
    if args[1] == "before-permission" {
        pause("REGISTERED", &gate)?;
    }
    let permit = store.permit_launch(&launch)?;
    if args[1] == "before-release" {
        pause("PERMITTED", &gate)?;
    }
    gate.release(permit)?;
    if args[1] == "after-release" {
        println!(
            "{}",
            object!({"state":"RELEASED", "process":gate.process(), "launcher_pid":gate.launcher_pid()})
        );
        std::io::stdout().flush().map_err(|_| Error("CONTROL_IO"))?;
    }
    let observed = gate.wait()?;
    if args[1] == "before-terminal-commit" {
        terminal_pause("EXIT_OBSERVED")?;
    }
    let result = observed.commit(&mut store, &launch)?;
    if args[1] == "after-terminal-commit" {
        terminal_pause("TERMINAL_COMMITTED")?;
    }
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
