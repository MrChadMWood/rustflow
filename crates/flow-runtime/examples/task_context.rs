//! Candidate context/admission and explicit fresh-task boundary driver.
//! Terminal execution can be committed; outputs remain NOT_RUN. Not a public workflow CLI.
#![forbid(unsafe_code)]
use flow_model::{
    Error, environment::Selection, identity, json, profile, value::exact_fields, worker::Binding,
};
use flow_runtime::{
    python_builder, python_worker,
    supervisor::{self, GatedChild},
    task_worker::TaskSession,
};
use flow_store::{AdmissionSpec, Snapshot, Store};
use serde_json::Value;
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};
fn read(path: &str) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    File::open(path)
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
    if args.len() != 5
        || ![
            "review",
            "stale-owner",
            "admit",
            "writer-secret-proposal",
            "driver-no-report-capability",
            "admit-repeat",
            "after-admission",
            "admit-bad-spawn",
            "admit-record-collision",
            "run-task",
            "run-task-detached",
            "run-task-detached-stop",
            "run-task-detached-thread-failure",
            "run-task-release-stop",
            "scalar-bad-slot",
            "scalar-missing-output",
            "file-before-commit",
            "file-missing-limit",
            "file-no-installed-capability",
            "file-forged-proposal",
            "before-task-execute",
            "permit-without-segment",
            "before-task-completion",
            "after-task-completion",
            "run-task-repeat-completion",
            "run-task-fixed-channel",
            "inspect-task-completion",
            "inspect-task-file",
            "hold-task-completion",
        ]
        .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&read(&args[3])?, true)?;
    let input = json::parse(&read(&args[4])?, profile.limits)?;
    let mut fields = vec!["command", "interpreter"];
    for field in ["secret_grants", "driver_resources"] {
        if input.get(field).is_some() {
            fields.push(field);
        }
    }
    exact_fields(input.as_object().ok_or(Error("ARGUMENTS"))?, &fields)?;
    if [
        "inspect-task-completion",
        "hold-task-completion",
        "inspect-task-file",
    ]
    .contains(&args[1].as_str())
    {
        let snapshot = Snapshot::open(Path::new(&args[2]), &profile)?;
        if args[1] == "inspect-task-file" {
            return snapshot.verify_task_file(
                input["command"]["command_id"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?,
            );
        }
        if args[1] == "hold-task-completion" {
            println!(
                "{}",
                serde_json::json!({"read_cut":snapshot.summary()?["read_cut"]})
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
        return Ok(snapshot
            .task_completion(
                input["command"]["command_id"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?,
            )?
            .unwrap_or(Value::Null));
    }
    let mut store = Store::open(Path::new(&args[2]), &profile)?;
    if [
        "run-task",
        "run-task-detached",
        "run-task-detached-stop",
        "run-task-detached-thread-failure",
        "run-task-release-stop",
        "scalar-bad-slot",
        "scalar-missing-output",
        "file-before-commit",
        "before-task-completion",
        "after-task-completion",
        "run-task-repeat-completion",
        "run-task-fixed-channel",
    ]
    .contains(&args[1].as_str())
        && let Some(receipt) = store.task_completion(&input["command"])?
    {
        return Ok(
            serde_json::json!({"status":"TASK_COMPLETION_COMMITTED","execution_observed":receipt["execution"],
                "completion_proposal":receipt["completion_proposal"],"completion_digest":receipt["completion_digest"],
                "process_result":{"receipt":receipt["process_receipt"],"quiescent":true,"log_hex":null,"replayed":true},
                "completion_committed":true,"required_outputs":receipt["required_outputs"],"output_commit":receipt["output_commit"],"reservation_released":true,
                "publication":receipt["publication"],"receipt":receipt,"replayed":true}),
        );
    }
    let observed = python_builder::environment_record(
        Path::new(input["interpreter"].as_str().ok_or(Error("ARGUMENTS"))?),
        &profile,
    )?;
    let p = &observed["payload"];
    let mut expected = store.stamp();
    if args[1] == "stale-owner" {
        expected.generation -= 1;
    }
    let report = store.review_construction_task(
        &expected,
        &input["command"],
        p["interpreter_identity"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?,
        p["interpreter_digest"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?,
        p["abi"].as_str().ok_or(Error("INVALID_RECORD"))?,
    )?;
    if ["review", "stale-owner"].contains(&args[1].as_str()) {
        return Ok(report);
    }
    let mut binding = Binding {
        channel_id: event("channel")?,
        incarnation: expected.incarnation.clone(),
        owner_generation: expected.generation as u64,
        run_id: event("run")?,
        attempt_id: event("attempt")?,
        segment_id: event("segment")?,
        task_path: input["command"]["arguments"]["task_path"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?
            .to_owned(),
    };
    if args[1] == "admit-record-collision" {
        binding.run_id = format!("run:r128:{}", "e".repeat(32));
    }
    if args[1] == "run-task-fixed-channel" {
        binding.channel_id = format!("channel:r128:{}", "e".repeat(32));
    }
    let mut request = python_worker::task_request(
        Path::new(input["interpreter"].as_str().ok_or(Error("ARGUMENTS"))?),
        Path::new(report["execution_cwd"].as_str().ok_or(Error("ARGUMENTS"))?),
        &binding,
        &profile,
    )?;
    request = store.file_task_spawn_request(&report, request)?;
    if args[1] == "file-missing-limit" {
        request
            .as_object_mut()
            .ok_or(Error("INVALID_SPAWN_REQUEST"))?
            .remove("file_size_limit_bytes");
    }
    if args[1] == "admit-bad-spawn" {
        request["bootstrap"]["binding"]["segment_id"] =
            format!("segment:r128:{}", "f".repeat(32)).into();
    }
    let launch_id = event("command")?;
    let selection = || -> Result<Selection<'_>, Error> {
        Ok(Selection {
            interpreter_identity: p["interpreter_identity"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            interpreter_digest: p["interpreter_digest"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            abi: p["abi"].as_str().ok_or(Error("INVALID_RECORD"))?,
            profile_id: &profile.profile_id,
        })
    };
    let admitted = store.admit_construction_task(
        &expected,
        AdmissionSpec {
            command: &input["command"],
            selection: selection()?,
            binding: &binding,
            launch_intent_id: &launch_id,
            spawn_request: &request,
        },
    )?;
    let receipt = admitted.receipt().clone();
    if args[1] == "writer-secret-proposal" {
        // Real fenced admission, but deliberately malformed untrusted completion.
        // Privacy policy must reject before envelope hashing/lifecycle checks;
        // no worker permission or credential resolution is performed here.
        let mut proposal = serde_json::json!({"major":1,"minor":0,"type":"COMPLETION_PROPOSED","message_id":"deliberately-invalid",
            "sequence":"1","channel_id":binding.channel_id,"incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),
            "run_id":binding.run_id,"attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path,
            "payload":{"tag":"map","entries":{"outcome":{"tag":"text","value":"SUCCEEDED"},"output_slots":{"tag":"list","items":[{"tag":"map","entries":{
                "output_name":{"tag":"text","value":"result"},"presence":{"tag":"text","value":"PRESENT"},"codec":{"tag":"text","value":"json"},
                "codec_version":{"tag":"text","value":"1"},"schema_id":{"tag":"null"},"value":{"tag":"text","value":"synthetic-writer-sensitive-proposal"}}}]},
                "effect_intent_ids":{"tag":"list","items":[]},"diagnostic_id":{"tag":"null"}}}});
        if !receipt["context"]["driver_authorization"].is_null() {
            fn typed(value: &Value) -> Value {
                match value {
                    Value::String(text) => serde_json::json!({"tag":"text","value":text}),
                    Value::Object(values) => {
                        serde_json::json!({"tag":"map","entries":values.iter().map(|(name,value)|(name.clone(),typed(value))).collect::<serde_json::Map<_,_>>()})
                    }
                    _ => unreachable!(),
                }
            }
            let subject = &receipt["context"]["driver_authorization"]["credential_use"]["reporting"]
                ["outputs"][0]["subject_id"];
            let report = serde_json::json!({"data":{"subject_id":subject,"version_id":"synthetic-writer-sensitive-proposal","byte_count":"8"},
                "check":{"subject_id":subject,"version_id":"synthetic-writer-sensitive-proposal","status":"PASS"},
                "metrics":{"subject_id":subject,"values":{"rows":"2"}}});
            proposal["payload"]["entries"]["output_slots"]["items"]=Value::Array(report.as_object().ok_or(Error("ARGUMENTS"))?.iter().map(|(name,value)|
                serde_json::json!({"tag":"map","entries":{"output_name":{"tag":"text","value":name},"presence":{"tag":"text","value":"PRESENT"},
                    "codec":{"tag":"text","value":"json"},"codec_version":{"tag":"text","value":"1"},"schema_id":{"tag":"null"},"value":typed(value)}})).collect());
        }
        return store.commit_task_completion(&admitted, &proposal, &Value::Null);
    }
    if [
        "run-task",
        "run-task-detached",
        "run-task-detached-stop",
        "run-task-detached-thread-failure",
        "run-task-release-stop",
        "driver-no-report-capability",
        "before-task-execute",
        "scalar-bad-slot",
        "scalar-missing-output",
        "file-before-commit",
        "file-no-installed-capability",
        "file-forged-proposal",
        "permit-without-segment",
        "before-task-completion",
        "after-task-completion",
        "run-task-repeat-completion",
        "run-task-fixed-channel",
    ]
    .contains(&args[1].as_str())
    {
        let launch = store.admitted_task_launch(&admitted, &request)?;
        let stages = store.prepare_task_file_stages(&admitted, &launch)?;
        let mut gate = GatedChild::spawn(
            &std::env::current_exe().map_err(|_| Error("EXECUTABLE_IO"))?,
            &launch,
            &request,
            &profile,
        )?;
        gate.restrict_log_capture(
            usize::try_from(flow_model::worker::unsigned(
                report["resources"]["log_bytes"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?,
            )?)
            .map_err(|_| Error("RESOURCE_LIMIT"))?,
        )?;
        if args[1] == "permit-without-segment" {
            store.register_launch(&launch, gate.process())?;
            let error = store
                .permit_launch(&launch)
                .err()
                .ok_or(Error("UNEXPECTED_PERMISSION"))?;
            return Err(error);
        }
        store.register_admitted_process(&admitted, &launch, gate.process())?;
        if args[1] == "run-task-release-stop" {
            println!(
                "{}",
                serde_json::json!({"state":"BEFORE_GATE_RELEASE","process":gate.process()})
            );
            std::io::stdout().flush().map_err(|_| Error("CONTROL_IO"))?;
            let mut release = [0; 8];
            std::io::stdin()
                .read_exact(&mut release)
                .map_err(|_| Error("CONTROL_IO"))?;
            if &release != b"release\n" {
                return Err(Error("CONTROL_IO"));
            }
            let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let flag = std::sync::Arc::clone(&stop);
            let trigger = std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(50));
                flag.store(true, std::sync::atomic::Ordering::Release);
            });
            let started = std::time::Instant::now();
            let result = gate.release_with_stop(store.permit_launch(&launch)?, &stop);
            trigger.join().map_err(|_| Error("CONTROL_IO"))?;
            let error = result.err().ok_or(Error("UNEXPECTED_GATE_RELEASE"))?;
            return Ok(
                serde_json::json!({"release_error":error.0,"elapsed_ms":started.elapsed().as_millis(),
                "cleanup":gate.stop().as_json(),"reservation_held":true,"completion_committed":false}),
            );
        }
        gate.release(store.permit_launch(&launch)?)?;
        let permit = store.task_execution_permit(&admitted)?;
        let session = TaskSession::connect(gate, &permit, &profile)?;
        if args[1] == "before-task-execute" {
            println!(
                "{}",
                serde_json::json!({"state":"TASK_FRAME_WITHHELD","process":session.process(),"launcher_pid":session.launcher_pid()})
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
        let grants = flow_runtime::secrets::EnvironmentGrants::new(
            &input
                .get("secret_grants")
                .cloned()
                .unwrap_or_else(|| serde_json::json!([])),
            profile.limits,
        )?
        .with_driver_resources(
            &input
                .get("driver_resources")
                .cloned()
                .unwrap_or_else(|| serde_json::json!([])),
            profile.limits,
        )?;
        let outcome = if args[1].starts_with("run-task-detached") {
            let running = session
                .start_with_grants(permit, &grants)
                .map_err(|failure| failure.error())?;
            // The writer remains usable while the owned worker executes. No
            // completion or capacity release exists merely because it started.
            if store.task_completion(&input["command"])?.is_some() {
                return Err(Error("UNEXPECTED_COMPLETION"));
            }
            let mut other = input["command"].clone();
            other["command_id"] = event("command")?.into();
            let other_binding = Binding {
                channel_id: event("channel")?,
                run_id: event("run")?,
                attempt_id: event("attempt")?,
                segment_id: event("segment")?,
                ..binding.clone()
            };
            let other_request = python_worker::task_request(
                Path::new(input["interpreter"].as_str().ok_or(Error("ARGUMENTS"))?),
                Path::new(report["execution_cwd"].as_str().ok_or(Error("ARGUMENTS"))?),
                &other_binding,
                &profile,
            )?;
            let refused = store
                .admit_construction_task(
                    &expected,
                    AdmissionSpec {
                        command: &other,
                        selection: selection()?,
                        binding: &other_binding,
                        launch_intent_id: &event("command")?,
                        spawn_request: &other_request,
                    },
                )
                .err()
                .ok_or(Error("UNEXPECTED_ADMISSION"))?;
            if refused != Error("RESOURCE_BUSY") {
                return Err(refused);
            }
            if args[1] == "run-task-detached-thread-failure" {
                let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                // An impossible virtual stack reservation forces the real OS
                // spawn failure without allocating physical memory or a worker.
                let failure = running
                    .spawn_wait_with_stop(
                        stop,
                        std::thread::Builder::new().stack_size(usize::MAX / 2),
                    )
                    .err()
                    .ok_or(Error("UNEXPECTED_THREAD_START"))?;
                if store.task_completion(&input["command"])?.is_some() {
                    return Err(Error("UNEXPECTED_COMPLETION"));
                }
                return Ok(serde_json::json!({"spawn_error":failure.reason().0,
                    "cleanup":failure.shutdown().as_json(),"completion_committed":false,"reservation_held":true}));
            }
            if args[1] == "run-task-detached-stop" {
                use std::sync::{
                    Arc,
                    atomic::{AtomicBool, Ordering},
                };
                let stop = Arc::new(AtomicBool::new(false));
                let signal = stop.clone();
                let worker = std::thread::spawn(move || running.wait_with_stop(signal));
                std::thread::sleep(std::time::Duration::from_millis(20));
                stop.store(true, Ordering::Release);
                let failure = worker
                    .join()
                    .map_err(|_| Error("TASK_WORKER_THREAD_PANIC"))?
                    .err()
                    .ok_or(Error("UNEXPECTED_COMPLETION"))?;
                if store.task_completion(&input["command"])?.is_some() {
                    return Err(Error("UNEXPECTED_COMPLETION"));
                }
                let held = store
                    .admit_construction_task(
                        &expected,
                        AdmissionSpec {
                            command: &other,
                            selection: selection()?,
                            binding: &other_binding,
                            launch_intent_id: &event("command")?,
                            spawn_request: &other_request,
                        },
                    )
                    .err()
                    .ok_or(Error("UNEXPECTED_ADMISSION"))?;
                if held != Error("RESOURCE_BUSY") {
                    return Err(held);
                }
                return Ok(serde_json::json!({"stop_reason":failure.reason().0,
                    "cleanup":failure.shutdown().as_json(),"completion_committed":false,"reservation_held":true}));
            }
            std::thread::spawn(move || running.wait())
                .join()
                .map_err(|_| Error("TASK_WORKER_THREAD_PANIC"))?
        } else {
            session.execute_with_grants(permit, &grants)
        };
        let observed = match outcome {
            Ok(observed) => observed,
            Err(failure) => {
                eprintln!(
                    "{}",
                    serde_json::json!({"task_error":failure.error().0,"abort_reason":failure.reason().0,"cleanup":failure.shutdown().as_json()})
                );
                return Err(failure.error());
            }
        };
        let local = observed.observe_local_exit(&mut store, &launch)?;
        if args[1] == "before-task-completion" {
            completion_pause("TASK_LOCAL_EXIT_RECORDED")?;
        }
        let proposal = local.proposal().clone();
        let process_receipt = local.process_receipt().clone();
        if args[1] == "driver-no-report-capability" {
            return store.commit_task_completion(&admitted, &proposal, &process_receipt);
        }
        if args[1] == "file-no-installed-capability" {
            return store.commit_task_completion(&admitted, &proposal, &process_receipt);
        }
        if args[1] == "file-forged-proposal" {
            let mut changed = proposal.clone();
            changed["payload"]["entries"]["output_slots"]["items"][0]["entries"]["path"] =
                serde_json::json!({"tag":"text","value":"/tmp/forged"});
            return store.commit_task_completion(&admitted, &changed, &process_receipt);
        }
        if args[1] == "file-before-commit" {
            let mut installed = std::collections::BTreeMap::new();
            let mut retained = std::collections::BTreeMap::new();
            let slots = proposal["payload"]["entries"]["output_slots"]["items"]
                .as_array()
                .ok_or(Error("INVALID_TASK_COMPLETION"))?;
            for (name, stage) in stages {
                let present = slots.iter().any(|slot| {
                    slot["entries"]["output_name"]["value"] == name
                        && slot["entries"]["presence"]["value"] == "PRESENT"
                });
                if present {
                    installed.insert(name, store.install_computed_blob(stage, &launch)?);
                } else {
                    retained.insert(name, store.retain_task_stage(stage, &launch)?);
                }
            }
            completion_pause("TASK_FILE_INSTALLED_BEFORE_COMMIT")?;
            return store.commit_output_set_completion(
                &admitted,
                &proposal,
                &process_receipt,
                installed,
                retained,
            );
        }
        if ["scalar-bad-slot", "scalar-missing-output"].contains(&args[1].as_str()) {
            let mut changed = proposal.clone();
            if args[1] == "scalar-missing-output" {
                changed["payload"]["entries"]["output_slots"]["items"] = serde_json::json!([]);
            } else {
                changed["payload"]["entries"]["output_slots"]["items"][0]["entries"]["codec"] =
                    serde_json::json!({"tag":"text","value":"pickle"});
            }
            return store.commit_task_completion(&admitted, &changed, &process_receipt);
        }
        let mut result = local.commit_outputs(&mut store, &admitted, &launch, stages)?;
        if args[1] == "run-task-detached" {
            result["detached_wait"] = true.into();
            result["detached_capacity_held"] = true.into();
        }
        if args[1] == "after-task-completion" {
            completion_pause("TASK_COMPLETION_COMMITTED")?;
        }
        if args[1] == "run-task-repeat-completion" {
            result["repeat_receipt"] =
                store.commit_task_completion(&admitted, &proposal, &process_receipt)?;
            let mut changed = proposal;
            let old = changed["payload"]["entries"]["outcome"]["value"]
                .as_str()
                .ok_or(Error("INVALID_TASK_COMPLETION"))?;
            changed["payload"]["entries"]["outcome"]["value"] = if old == "SUCCEEDED" {
                "FAILED"
            } else {
                "SUCCEEDED"
            }
            .into();
            result["conflict_error"] = store
                .commit_task_completion(&admitted, &changed, &process_receipt)
                .err()
                .ok_or(Error("UNEXPECTED_COMPLETION"))?
                .0
                .into();
        }
        return Ok(result);
    }
    if args[1] == "after-admission" {
        println!("{}", serde_json::json!({"state":"ADMISSION_COMMITTED"}));
        std::io::stdout().flush().map_err(|_| Error("CONTROL_IO"))?;
        let mut release = [0; 8];
        std::io::stdin()
            .read_exact(&mut release)
            .map_err(|_| Error("CONTROL_IO"))?;
        if &release != b"release\n" {
            return Err(Error("CONTROL_IO"));
        }
    }
    if args[1] == "admit-repeat" {
        let repeated = store
            .admit_construction_task(
                &expected,
                AdmissionSpec {
                    command: &input["command"],
                    selection: selection()?,
                    binding: &binding,
                    launch_intent_id: &launch_id,
                    spawn_request: &request,
                },
            )?
            .receipt()
            .clone();
        let mut other = input["command"].clone();
        other["command_id"] = event("command")?.into();
        let error = store
            .admit_construction_task(
                &expected,
                AdmissionSpec {
                    command: &other,
                    selection: selection()?,
                    binding: &binding,
                    launch_intent_id: &launch_id,
                    spawn_request: &request,
                },
            )
            .err()
            .ok_or(Error("UNEXPECTED_ADMISSION"))?;
        return Ok(
            serde_json::json!({"receipt":receipt,"repeat_receipt":repeated,"other_command_error":error.0}),
        );
    }
    Ok(receipt)
}
fn completion_pause(state: &str) -> Result<(), Error> {
    println!("{}", serde_json::json!({"state":state}));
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
fn event(domain: &str) -> Result<String, Error> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    Ok(format!("{domain}:r128:{}", identity::hex(&bytes)))
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("__native_gate") {
        std::process::exit(supervisor::gate_entry().unwrap_or(125));
    }
    match run() {
        Ok(value) => println!("{value}"),
        Err(error) => {
            eprintln!("{}", error.0);
            std::process::exit(1)
        }
    }
}
