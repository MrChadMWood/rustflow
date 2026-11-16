//! Actual opaque argv output commit/replay boundaries, not workflow publication.
#![forbid(unsafe_code)]
use flow_model::{Error, identity, json, profile, value::exact_fields};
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
fn pause(
    state: &str,
    receipt: Option<&Value>,
    replacement_error: Option<&str>,
) -> Result<(), Error> {
    println!(
        "{}",
        object!({"state":state,"receipt":receipt,"replacement_error":replacement_error})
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
fn run(args: &[String]) -> Result<Value, Error> {
    if args.len() != 5 {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&input(&args[3], 65536)?, true)?;
    let config = json::parse(&input(&args[4], 16384)?, profile.limits)?;
    if [
        "quarantine",
        "quarantine-before-rename",
        "quarantine-before-commit",
    ]
    .contains(&args[1].as_str())
    {
        let prepared =
            flow_store::prepare_stage_quarantine(Path::new(&args[2]), &profile, &config)?;
        if args[1] == "quarantine-before-rename" {
            pause("QUARANTINE_INTENDED_BEFORE_RENAME", None, None)?;
        }
        let retained = prepared.retain()?;
        if args[1] == "quarantine-before-commit" {
            pause("QUARANTINE_RETAINED_BEFORE_COMMIT", None, None)?;
        }
        return Ok(object!({"quarantine":retained.commit()?}));
    }
    if [
        "inspect",
        "inspect-pending",
        "inspect-pending-expired",
        "inspect-pending-hold",
    ]
    .contains(&args[1].as_str())
    {
        exact_fields(
            config.as_object().ok_or(Error("ARGUMENTS"))?,
            &["intent_id"],
        )?;
        let snapshot = Snapshot::open(Path::new(&args[2]), &profile)?;
        let id = config["intent_id"].as_str().ok_or(Error("ARGUMENTS"))?;
        if args[1] == "inspect-pending-expired" {
            let wait = profile
                .limit("reader_lifetime_ms")?
                .checked_add(1)
                .filter(|millis| *millis <= 10000)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            std::thread::sleep(std::time::Duration::from_millis(wait as u64));
        }
        if args[1] != "inspect" {
            if args[1] == "inspect-pending-hold" {
                pause("PENDING_READER_GUARD_HELD", None, None)?;
            }
            return Ok(object!({"pending":snapshot.pending_file_output(id)?}));
        }
        let receipt = snapshot.file_output_receipt(id)?;
        return Ok(object!({"receipt":receipt,"current_content":"VERIFIED_IF_COMMITTED"}));
    }
    if ![
        "run",
        "intent-only",
        "after-output-intent",
        "after-stage",
        "before-stage-registration",
        "skip-stage-registration",
        "after-release",
        "before-install",
        "before-commit",
        "after-commit",
        "missing-limit",
        "mismatched-limit",
        "pending-old-cut",
        "pending-cut-pause",
    ]
    .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    exact_fields(
        config.as_object().ok_or(Error("ARGUMENTS"))?,
        &[
            "interpreter",
            "producer",
            "size_bytes",
            "mode",
            "expected_digest",
            "launch_intent_id",
            "output_intent_id",
            "codec",
            "codec_version",
        ],
    )?;
    let text = |key: &str| config[key].as_str().ok_or(Error("ARGUMENTS"));
    let mut store = Store::open(Path::new(&args[2]), &profile)?;
    let stage_path = store.artifact_staging_path()?;
    let mut launch_request = object!({"argv":[text("interpreter")?,"-I","-S","-B",text("producer")?,stage_path,text("size_bytes")?,text("mode")?],
        "cwd":std::path::absolute(&args[2]).map_err(|_|Error("ARGUMENTS"))?,"environment":{},"file_size_limit_bytes":text("size_bytes")?});
    if args[1] == "missing-limit" {
        launch_request
            .as_object_mut()
            .ok_or(Error("ARGUMENTS"))?
            .remove("file_size_limit_bytes");
    }
    if args[1] == "mismatched-limit" {
        let limit = flow_model::worker::unsigned(text("size_bytes")?)?
            .checked_sub(1)
            .ok_or(Error("ARGUMENTS"))?;
        launch_request["file_size_limit_bytes"] = limit.to_string().into();
    }
    let request = object!({"intent_id":text("output_intent_id")?,"launch_id":text("launch_intent_id")?,
        "launch_request_digest":identity::blob_digest(&identity::canonical(&launch_request,profile.limits)?),"output_name":"result",
        "codec":text("codec")?,"codec_version":text("codec_version")?,"schema_id":null,
        "expected_digest":text("expected_digest")?,"expected_bytes":text("size_bytes")?});
    if let Some(receipt) = store.file_output_receipt(&request)? {
        return Ok(
            object!({"receipt":receipt,"replayed":true,"current_content":"NOT_RECHECKED_BY_REPLAY"}),
        );
    }
    let launch = store.begin_launch(text("launch_intent_id")?, &launch_request)?;
    let intent = store.prepare_file_output(&launch, &request)?;
    let prior_cut = Snapshot::open(Path::new(&args[2]), &profile)?;
    if args[1] == "after-output-intent" {
        pause("OUTPUT_INTENDED_BEFORE_STAGE", None, None)?;
    }
    if args[1] == "intent-only" {
        return Ok(object!({"state":"INTENT_WITHOUT_STAGE","output_commit":"NOT_COMMITTED"}));
    }
    let stage = store.begin_artifact_stage(&launch)?;
    if args[1] == "before-stage-registration" {
        pause("STAGE_CREATED_BEFORE_REGISTRATION", None, None)?;
    }
    let stage = if args[1] == "skip-stage-registration" {
        stage
    } else {
        store.register_artifact_stage(stage, &launch)?
    };
    if args[1] == "after-stage" {
        pause("STAGE_CREATED_BEFORE_SPAWN", None, None)?;
    }
    let mut gate = GatedChild::spawn(
        &std::env::current_exe().map_err(|_| Error("EXECUTABLE_IO"))?,
        &launch,
        &launch_request,
        &profile,
    )?;
    store.register_launch(&launch, gate.process())?;
    gate.release(store.permit_launch(&launch)?)?;
    if args[1] == "after-release" {
        println!(
            "{}",
            object!({"state":"RELEASED","process":gate.process(),"launcher_pid":gate.launcher_pid()})
        );
        std::io::stdout().flush().map_err(|_| Error("CONTROL_IO"))?;
    }
    let exit = gate.wait()?.commit(&mut store, &launch)?;
    if args[1] == "before-install" {
        pause("WRITERS_QUIESCENT_BEFORE_INSTALL", None, None)?;
    }
    let installed = store.install_blob(stage, &launch, text("expected_digest")?)?;
    if args[1] == "before-commit" {
        let rejected = store
            .begin_launch(
                "command:r128:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                &launch_request,
            )
            .err()
            .ok_or(Error("OUTPUT_REPLACEMENT_ACCEPTED"))?;
        pause("DURABLE_BLOB_BEFORE_OUTPUT_COMMIT", None, Some(rejected.0))?;
    }
    let blob = installed.report();
    let receipt = store.commit_file_output(intent, installed)?;
    let prior_cut_has_output = prior_cut
        .file_output_receipt(text("output_intent_id")?)?
        .is_some();
    if args[1] == "pending-cut-pause" {
        pause("OUTPUT_COMMITTED_BEFORE_PENDING_READ", None, None)?;
    }
    if ["pending-old-cut", "pending-cut-pause"].contains(&args[1].as_str()) {
        return Ok(
            object!({"prior_pending":prior_cut.pending_file_output(text("output_intent_id")?)?,
            "current_pending":Snapshot::open(Path::new(&args[2]),&profile)?.pending_file_output(text("output_intent_id")?)?}),
        );
    }
    if args[1] == "after-commit" {
        pause("OUTPUT_COMMIT_BEFORE_ACK", Some(&receipt), None)?;
    }
    Ok(
        object!({"receipt":receipt,"blob":blob,"process_result":exit,"replayed":false,"prior_cut_has_output":prior_cut_has_output,"workflow_publication":"NOT_PUBLISHED"}),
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
