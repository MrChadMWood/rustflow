//! Real sibling-channel adversary in two independent one-task workspace lanes.
//! This fixture never disables channel validation or changes profile capacity.
#![forbid(unsafe_code)]
use flow_model::{
    Error,
    environment::Selection,
    identity, json, profile,
    value::exact_fields,
    worker::{self, Binding, Sender},
};
use flow_runtime::{
    python_builder, python_worker,
    supervisor::{self, GatedChild},
    task_worker::TaskSession,
};
use flow_store::{AdmissionSpec, AdmittedTask, LaunchIntent, Store};
use serde_json::{Value, json as object};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};
fn read(path: &Path, cap: usize) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(|_| Error("INPUT_IO"))?
        .take(cap.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))? as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("INPUT_IO"))?;
    if bytes.len() > cap {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(bytes)
}
fn event(domain: &str) -> Result<String, Error> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    Ok(format!("{domain}:r128:{}", identity::hex(&bytes)))
}
fn prepare(
    store: &mut Store<'_>,
    command: &Value,
    interpreter: &Path,
    profile: &profile::OperationalProfile,
) -> Result<(AdmittedTask, LaunchIntent, GatedChild), Error> {
    let environment = python_builder::environment_record(interpreter, profile)?;
    let p = &environment["payload"];
    let selected = Selection {
        interpreter_identity: p["interpreter_identity"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?,
        interpreter_digest: p["interpreter_digest"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?,
        abi: p["abi"].as_str().ok_or(Error("INVALID_RECORD"))?,
        profile_id: &profile.profile_id,
    };
    let owner = store.stamp();
    let context = store.review_construction_task(
        &owner,
        command,
        selected.interpreter_identity,
        selected.interpreter_digest,
        selected.abi,
    )?;
    let binding = Binding {
        channel_id: event("channel")?,
        incarnation: owner.incarnation.clone(),
        owner_generation: owner.generation as u64,
        run_id: event("run")?,
        attempt_id: event("attempt")?,
        segment_id: event("segment")?,
        task_path: command["arguments"]["task_path"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?
            .to_owned(),
    };
    let request = python_worker::task_request(
        interpreter,
        Path::new(
            context["execution_cwd"]
                .as_str()
                .ok_or(Error("ARGUMENTS"))?,
        ),
        &binding,
        profile,
    )?;
    let admitted = store.admit_construction_task(
        &owner,
        AdmissionSpec {
            command,
            selection: selected,
            binding: &binding,
            launch_intent_id: &event("command")?,
            spawn_request: &request,
        },
    )?;
    let launch = store.admitted_task_launch(&admitted, &request)?;
    let mut gate = GatedChild::spawn(
        &std::env::current_exe().map_err(|_| Error("EXECUTABLE_IO"))?,
        &launch,
        &request,
        profile,
    )?;
    store.register_admitted_process(&admitted, &launch, gate.process())?;
    gate.release(store.permit_launch(&launch)?)?;
    Ok((admitted, launch, gate))
}
fn run(args: &[String]) -> Result<Value, Error> {
    if args.len() != 3 {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&read(Path::new(&args[1]), 65536)?, true)?;
    let input = json::parse(&read(Path::new(&args[2]), 65536)?, profile.limits)?;
    exact_fields(
        input.as_object().ok_or(Error("ARGUMENTS"))?,
        &[
            "workspace_a",
            "workspace_b",
            "command_a",
            "command_b",
            "interpreter",
            "binding_file",
            "forged_file",
        ],
    )?;
    let text = |key: &str| input[key].as_str().ok_or(Error("ARGUMENTS"));
    let interpreter = Path::new(text("interpreter")?);
    let mut store_a = Store::open(Path::new(text("workspace_a")?), &profile)?;
    let mut store_b = Store::open(Path::new(text("workspace_b")?), &profile)?;
    let (admitted_a, _launch_a, gate_a) =
        prepare(&mut store_a, &input["command_a"], interpreter, &profile)?;
    let (admitted_b, launch_b, gate_b) =
        prepare(&mut store_b, &input["command_b"], interpreter, &profile)?;
    let permit_a = store_a.task_execution_permit(&admitted_a)?;
    let permit_b = store_b.task_execution_permit(&admitted_b)?;
    let session_a = TaskSession::connect(gate_a, &permit_a, &profile)?;
    let session_b = TaskSession::connect(gate_b, &permit_b, &profile)?;
    let process_a = session_a.process().clone();
    let process_b = session_b.process().clone();
    File::create(text("binding_file")?)
        .and_then(|mut f| {
            f.write_all(
                &serde_json::to_vec(&admitted_b.receipt()["binding"])
                    .map_err(std::io::Error::other)?,
            )
        })
        .map_err(|_| Error("INPUT_IO"))?;
    let failure = match session_a.execute(permit_a) {
        Ok(_) => return Err(Error("FORGERY_ACCEPTED")),
        Err(failure) => failure,
    };
    if failure.error().0 != "CHANNEL_BINDING_MISMATCH" {
        return Err(failure.error());
    }
    let attacker_completed = store_a.task_completion(&input["command_a"])?.is_some();
    let victim_completed_before_grant = store_b.task_completion(&input["command_b"])?.is_some();
    if attacker_completed || victim_completed_before_grant {
        return Err(Error("UNAUTHORIZED_COMPLETION"));
    }
    let forged = json::parse(
        &read(
            Path::new(text("forged_file")?),
            profile.limit("ipc_frame_bytes")?,
        )?,
        profile.limits,
    )?;
    let victim_binding =
        python_worker::parse_binding(&admitted_b.receipt()["binding"], profile.limits)?;
    let payload_only_would_accept =
        worker::validate(forged, &victim_binding, Sender::Worker, 1, profile.limits).is_ok();
    if !payload_only_would_accept {
        return Err(Error("NEGATIVE_CONTROL_NOT_OBSERVED"));
    }
    let victim = session_b
        .execute(permit_b)
        .map_err(Error::from)?
        .observe_local_exit(&mut store_b, &launch_b)?
        .commit(&mut store_b, &admitted_b)?;
    Ok(
        object!({"scope":"REAL_SIBLINGS_TWO_INDEPENDENT_WORKSPACE_LANES","attacker_error":failure.error().0,
        "attacker_cleanup":failure.shutdown().as_json(),"process_a":process_a,"process_b":process_b,
        "attacker_completed":attacker_completed,"victim_completed_before_grant":victim_completed_before_grant,
        "payload_only_negative_control_would_accept":payload_only_would_accept,"victim_result":victim}),
    )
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
