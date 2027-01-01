//! Frontend identity adapter over existing native APIs; no new product semantics.
//! SOURCE execution and construction reads share the existing owner on an owned fixture.
use flow_model::{Error, identity, json, profile};
use flow_runtime::sdk_bundle::SdkPackage;
use serde_json::{Value, json as object};
use std::io::Read;

fn run() -> Result<Value, Error> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 3 {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(
        &std::fs::read(&args[2]).map_err(|_| Error("INPUT_IO"))?,
        true,
    )?;
    if args[1] == "bundle" {
        let package = SdkPackage::shipped(&profile)?;
        return Ok(object!({"manifest":package.manifest(),"description":package.description()}));
    }
    if ![
        "normalize",
        "run",
        "semantic-binding",
        "init-semantic",
        "init-layout",
    ]
    .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    let mut raw = Vec::new();
    std::io::stdin()
        .take(profile.limits.bytes as u64 + 1)
        .read_to_end(&mut raw)
        .map_err(|_| Error("INPUT_IO"))?;
    let input = json::parse(&raw, profile.limits)?;
    if args[1] == "init-semantic" || args[1] == "init-layout" {
        let initializer = if args[1] == "init-layout" {
            flow_store::Initializer::prepare_module_layout_v2
        } else {
            flow_store::Initializer::prepare_module_identity_v1
        };
        let receipt = initializer(
            std::path::Path::new(input["workspace"].as_str().ok_or(Error("ARGUMENTS"))?),
            input["intent"].as_str().ok_or(Error("ARGUMENTS"))?,
            &profile,
        )?
        .finish()?;
        return Ok(object!({"data":receipt}));
    }
    if args[1] == "semantic-binding" {
        let source = input["source"].as_str().ok_or(Error("ARGUMENTS"))?;
        let descriptor = flow_model::prepared_identity::derive(
            source,
            &input["interpreter_identity"],
            profile.limits,
        )?;
        if let Some(proposed) = input.get("descriptor") {
            // This mode is a native boundary control, not worker permission.
            if !flow_model::prepared_identity::is_semantic(proposed) {
                return Err(Error("IMPLEMENTATION_BINDING_MISMATCH"));
            }
            flow_model::prepared_identity::verify(source, proposed, profile.limits)?;
            if let Some(callable) = input.get("callable") {
                flow_model::prepared_identity::verify_callable(proposed, callable)?;
            }
        }
        return Ok(object!({"descriptor":descriptor}));
    }
    if args[1] == "run" {
        let mut store = flow_store::Store::open(
            std::path::Path::new(input["workspace"].as_str().ok_or(Error("ARGUMENTS"))?),
            &profile,
        )?;
        let outcome = flow_runtime::source::execute(
            &mut store,
            &profile,
            &input["command"],
            &std::env::current_exe().map_err(|_| Error("INPUT_IO"))?,
        )?;
        let view = store.workflow_progress_view(
            outcome["workflow"]["workflow_id"]
                .as_str()
                .ok_or(Error("ARGUMENTS"))?,
        )?;
        let construction = view
            .initial()
            .get("construction")
            .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
        return Ok(object!({"outcome":outcome,"construction":construction}));
    }
    let context = &input["context"];
    let payload = flow_core::normalize::definition(
        input["definition"].clone(),
        &context["implementation_identity"],
        &context["environment_id"],
        context["policy_id"].as_str().ok_or(Error("ARGUMENTS"))?,
        &context["resources"],
        &profile,
    )
    .map_err(|rejection| rejection.error)?;
    Ok(object!({"schema_version":1,"record_type":"definition",
        "record_id":identity::content_id("definition", &payload, profile.limits)?,
        "payload":payload}))
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("__native_gate") {
        std::process::exit(flow_runtime::supervisor::gate_entry().unwrap_or(125));
    }
    match run() {
        Ok(value) => println!("{value}"),
        Err(error) => {
            eprintln!("{}", error.0);
            std::process::exit(2);
        }
    }
}
