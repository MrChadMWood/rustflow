//! Development driver through PythonWorkflow; never an alternate executor.
use flow_model::{Error, effects::EffectRequest, json, profile};
use flow_runtime::{python::PythonWorkflow, supervisor};
use flow_store::{Snapshot, Store};
use serde_json::{Value, json};
use std::{
    io::{Read, Write},
    path::Path,
};

#[path = "external_effect/controls.rs"]
mod controls;

fn pause(approvals: &Value) -> Result<(), Error> {
    println!(
        "{}",
        json!({"state":"EFFECTS_APPROVED","approvals":approvals})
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

fn run(args: &[String]) -> Result<Value, Error> {
    if args.len() != 5 {
        return Err(Error("ARGUMENTS"));
    }
    let p = profile::parse(&read(&args[3])?, true)?;
    let mut input = json::parse(&read(&args[4])?, p.limits)?;
    if args[1] == "inspect" {
        return Ok(Snapshot::open(Path::new(&args[2]), &p)?
            .external_effect(input["command_id"].as_str().ok_or(Error("ARGUMENTS"))?)?
            .unwrap_or(Value::Null));
    }
    if args[1] == "inspect-completion" {
        return Ok(Snapshot::open(Path::new(&args[2]), &p)?
            .task_completion(input["command_id"].as_str().ok_or(Error("ARGUMENTS"))?)?
            .unwrap_or(Value::Null));
    }
    if args[1] == "reconcile" {
        return Store::reconcile_external_effect_at(
            Path::new(&args[2]),
            &p,
            input["command_id"].as_str().ok_or(Error("ARGUMENTS"))?,
            input["operation_id"].as_str().ok_or(Error("ARGUMENTS"))?,
            flow_model::effects::EffectCertainty::parse(
                input["certainty"].as_str().ok_or(Error("ARGUMENTS"))?,
            )?,
            &input["evidence"],
        );
    }
    if args[1] == "publish-retained" {
        return Store::recover_retained_task_completion(
            Path::new(&args[2]),
            &p,
            &input["command"],
            input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?,
        );
    }
    if ![
        "run",
        "pause-approved",
        "approve-only",
        "recover",
        "retain",
        "reapprove",
        "generic",
    ]
    .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    let mut store = if args[1] == "recover" {
        Store::recover_workflow_execution(Path::new(&args[2]), &p, &input["command"])?
    } else {
        Store::open(Path::new(&args[2]), &p)?
    };
    // Compose the existing SOURCE compiler and workflow under one owner. A
    // reopened store must not implicitly renew validator-generation authority.
    if let Some(source) = input.get("source_command") {
        if source["operation"] == "run_source" {
            let grants = flow_runtime::secrets::EnvironmentGrants::new(
                input.get("secret_grants").unwrap_or(&json!([])),
                p.limits,
            )?
            .with_result_reporting(
                flow_model::result_reporting::ResultReporting::parse(
                    input.get("result_reporting"),
                )?,
            );
            let enrollment = (
                input["task_path"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?
                    .to_owned(),
                EffectRequest::parse(&input["effect"], p.limits)?,
            );
            return flow_runtime::source::execute_with_effects(
                &mut store,
                &p,
                source,
                &std::env::current_exe().map_err(|_| Error("INPUT_IO"))?,
                grants,
                &[enrollment],
            );
        }
        if source["operation"] != "compile_source" {
            return Err(Error("ARGUMENTS"));
        }
        let grants = flow_runtime::secrets::EnvironmentGrants::new(
            input.get("secret_grants").unwrap_or(&json!([])),
            p.limits,
        )?
        .with_result_reporting(flow_model::result_reporting::ResultReporting::parse(
            input.get("result_reporting"),
        )?);
        let compiled = flow_runtime::source::execute_with_grants(
            &mut store,
            &p,
            source,
            &std::env::current_exe().map_err(|_| Error("INPUT_IO"))?,
            grants,
        )?;
        input["command"]["arguments"]["construction_id"] =
            compiled["definition_ref"]["construction_id"].clone();
        input["command"]["arguments"]["construction_request_digest"] =
            compiled["definition_ref"]["construction_request_digest"].clone();
    }
    let grants = flow_runtime::secrets::EnvironmentGrants::new(
        input.get("secret_grants").unwrap_or(&json!([])),
        p.limits,
    )?
    .with_result_reporting(flow_model::result_reporting::ResultReporting::parse(
        input.get("result_reporting"),
    )?);
    let mut workflow = PythonWorkflow::prepare_with_grants(
        &mut store,
        &p,
        &input["command"],
        Path::new(input["interpreter"].as_str().ok_or(Error("ARGUMENTS"))?),
        &std::env::current_exe().map_err(|_| Error("INPUT_IO"))?,
        grants,
    )?;
    let enrollments = input.get("effects").cloned().unwrap_or_else(|| {
        json!([{
        "task_path":input["task_path"],"effect":input["effect"]}])
    });
    // Native retained-input controls first complete the real file producer.
    if input["complete_first_task"] == true {
        workflow.step()?.ok_or(Error("ARGUMENTS"))?;
    }
    let mut approvals = Vec::new();
    for enrollment in enrollments.as_array().ok_or(Error("ARGUMENTS"))? {
        let request = EffectRequest::parse(&enrollment["effect"], p.limits)?;
        approvals.push(workflow.approve_external_effect(
            enrollment["task_path"].as_str().ok_or(Error("ARGUMENTS"))?,
            &request,
        )?);
    }
    let approval = approvals.first().cloned().unwrap_or(Value::Null);
    if args[1] == "reapprove" {
        return workflow.approve_external_effect(
            input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?,
            &EffectRequest::parse(&input["replacement_effect"], p.limits)?,
        );
    }
    if args[1] == "approve-only" {
        return Ok(json!({"approvals":approvals}));
    }
    if args[1] == "pause-approved" {
        pause(&json!(approvals))?;
    }
    if args[1] == "retain" || args[1] == "generic" {
        drop(workflow);
        return controls::retain(
            &mut store,
            &p,
            &input,
            &std::env::current_exe().map_err(|_| Error("INPUT_IO"))?,
        );
    }
    let mut failure = None;
    loop {
        match workflow.step() {
            Ok(Some(_)) => continue,
            Ok(None) => break,
            Err(error) => {
                failure = Some(error);
                break;
            }
        }
    }
    let finalized = match workflow.finish() {
        Ok(value) => value,
        Err(error) => json!({"error":error.0}),
    };
    Ok(match failure {
        Some(error) => {
            json!({"approval":approval,"approvals":approvals,"outcome":{"error":error.0},"finalization_after_error":finalized})
        }
        None => json!({"approval":approval,"approvals":approvals,"outcome":finalized}),
    })
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("__native_gate") {
        std::process::exit(supervisor::gate_entry().unwrap_or(125));
    }
    match run(&args) {
        Ok(value) => println!("{value}"),
        Err(error) => {
            eprintln!("{}", error.0);
            std::process::exit(1);
        }
    }
}
