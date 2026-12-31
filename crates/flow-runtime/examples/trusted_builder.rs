//! Explicit trusted authoring fixture, not workflow execution or public CLI.
#![forbid(unsafe_code)]
use flow_model::{
    Error, capture_policy, execution_policy, identity, json, profile, source::CapturedSource,
    value::exact_fields, worker::Binding,
};
use flow_runtime::{
    python_builder::{self, BuilderSession},
    supervisor::{self, GatedChild},
};
use flow_store::Store;
use serde_json::{Value, json as object};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};

#[path = "trusted_builder/named.rs"]
mod named;
#[path = "trusted_builder/named_codec.rs"]
mod named_codec;
#[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
#[path = "trusted_builder/named_decoder.rs"]
mod named_decoder;
#[path = "trusted_builder/named_yaml.rs"]
mod named_yaml;

fn read(path: &str, maximum: usize) -> Result<Vec<u8>, Error> {
    let file: File = rustix::fs::open(
        path,
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::CLOEXEC
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::NONBLOCK,
        rustix::fs::Mode::empty(),
    )
    .map_err(|_| Error("INPUT_IO"))?
    .into();
    if !file.metadata().map_err(|_| Error("INPUT_IO"))?.is_file() {
        return Err(Error("INPUT_IO"));
    }
    let mut bytes = Vec::new();
    file.take(maximum.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))? as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("INPUT_IO"))?;
    if bytes.len() > maximum {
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
fn pause(state: &str, process: &Value, launcher: u32) -> Result<(), Error> {
    println!(
        "{}",
        object!({"state":state,"process":process,"launcher_pid":launcher})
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
    // A fixture step whose oracle is not elapsed time (a test's setup build)
    // holds this process's owner and reader clock, so its compile approval
    // cannot expire because the host was slow. Deadline-subject steps do
    // not set it.
    #[cfg(target_os = "linux")]
    if std::env::var_os("TRUSTED_BUILDER_HOLD_OWNER_CLOCK").is_some() {
        flow_store::invocation_clock_fixture::hold_owner_clock();
    }
    #[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
    if let [
        _,
        mode,
        workspace,
        profile,
        selector,
        scratch,
        interpreter,
        installed,
        reviewed_sdk,
        control,
    ] = args
        && mode == "reviewed-named-decoder-fixture"
    {
        let profile = profile::parse(&read(profile, 65536)?, true)?;
        let selector = json::parse(&read(selector, 65536)?, profile.limits)?;
        return named_decoder::journey(
            Path::new(workspace),
            &profile,
            &selector,
            Path::new(scratch),
            Path::new(interpreter),
            Path::new(installed),
            Path::new(reviewed_sdk),
            control,
        );
    }
    if let [
        _,
        mode,
        workspace,
        profile,
        selector,
        database,
        interpreter,
        cas,
        controls @ ..,
    ] = args
        && mode == "named-native-journey"
    {
        let profile = profile::parse(&read(profile, 65536)?, true)?;
        let selector = json::parse(&read(selector, 65536)?, profile.limits)?;
        let (_, proof, _) = named::read_plan(Path::new(workspace), &profile, &selector)?;
        return named::native::journey(
            &proof,
            &profile,
            Path::new(database),
            Path::new(interpreter),
            Path::new(cas),
            match controls {
                [] => None,
                [control] => Some(control.as_str()),
                _ => return Err(Error("ARGUMENTS")),
            },
        );
    }
    if let [
        _,
        mode,
        workspace,
        profile,
        selector,
        database,
        interpreter,
        control,
    ] = args
        && mode == "named-native-resolve"
    {
        let profile = profile::parse(&read(profile, 65536)?, true)?;
        let selector = json::parse(&read(selector, 65536)?, profile.limits)?;
        let (_, proof, _) = named::read_plan(Path::new(workspace), &profile, &selector)?;
        return named::native::resolve(
            &proof,
            &profile,
            Path::new(database),
            Path::new(interpreter),
            control,
        );
    }
    if let [_, mode, workspace, profile, selector, database, interpreter] = args
        && mode == "named-native-preimport"
    {
        let profile = profile::parse(&read(profile, 65536)?, true)?;
        let selector = json::parse(&read(selector, 65536)?, profile.limits)?;
        let (_, proof, _) = named::read_plan(Path::new(workspace), &profile, &selector)?;
        return named::native::preimport(
            &proof,
            &profile,
            Path::new(database),
            Path::new(interpreter),
        );
    }
    if let [_, mode, workspace, profile, selector, options @ ..] = args
        && matches!(
            mode.as_str(),
            "named-plan" | "named-native-plan" | "named-native-producer-attempt"
        )
    {
        let profile = profile::parse(&read(profile, 65536)?, true)?;
        let selector = json::parse(&read(selector, 65536)?, profile.limits)?;
        if mode != "named-plan" {
            let (database, paused) = match options {
                [database] => (database, false),
                [database, flag] if flag == "--after-named-proof" => (database, true),
                _ => return Err(Error("ARGUMENTS")),
            };
            let origin = {
                let (_, proof, _) = named::read_plan(Path::new(workspace), &profile, &selector)?;
                flow_store::native_task::SdkNamedOrigin::new(&proof, &profile)
                    .map_err(|_| Error("NAMED_NATIVE_PROJECTION"))?
            };
            if paused {
                pause("NAMED_PROOF_CHECKED", &Value::Null, 0)?;
            }
            return if mode == "named-native-producer-attempt" {
                named::native::producer_attempt::probe(&origin, Path::new(database))
            } else {
                named::native::probe(&origin, Path::new(database))
            };
        }
        let interpreter = match options {
            [] => None,
            [interpreter] => Some(Path::new(interpreter)),
            _ => return Err(Error("ARGUMENTS")),
        };
        return named::check(Path::new(workspace), &profile, &selector, interpreter);
    }
    if args.get(5).map(String::as_str) != Some("--trust-project") {
        return Err(Error("TRUST_REQUIRED"));
    }
    if ![
        "build",
        "build-reviewed-named-codec",
        "build-reviewed-named-yaml",
        "build-trusted-results",
        "before-permission",
        "before-compile",
        "before-construction-commit",
        "after-construction-commit",
        "invalid-group-proposal",
        "invalid-source-map-controls",
        "invalid-configuration-proof",
        "configuration-omission-repeat",
        "repeat-construction-commit",
        "semantic-identity-controls",
        "semantic-identity-missing-capability",
        "semantic-identity-encoding-cookie",
    ]
    .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    let profile = profile::parse(&read(&args[3], 65536)?, true)?;
    let input = json::parse(&read(&args[4], 65536)?, profile.limits)?;
    exact_fields(
        input.as_object().ok_or(Error("ARGUMENTS"))?,
        &["interpreter", "source_path", "cwd", "capture_policy_id"],
    )?;
    let text = |field: &str| input[field].as_str().ok_or(Error("ARGUMENTS"));
    let (reviewed_yaml, reviewed_codec) = match (args[1].as_str(), &args[6..]) {
        ("build-reviewed-named-yaml", [yaml, review]) => (
            Some(named_yaml::Review::read(
                yaml,
                review,
                text("source_path")?,
                Path::new(text("interpreter")?),
                &profile,
            )?),
            None,
        ),
        ("build-reviewed-named-codec", [definition]) => (
            None,
            Some(named_codec::Review::read(
                definition,
                text("source_path")?,
                Path::new(text("interpreter")?),
                &profile,
            )?),
        ),
        ("build-reviewed-named-yaml" | "build-reviewed-named-codec", _) | (_, [_, ..]) => {
            return Err(Error("ARGUMENTS"));
        }
        (_, []) => (None, None),
    };
    let mut store = Store::open(Path::new(&args[2]), &profile)?;
    let construction_intent = "command:r128:77777777777777777777777777777777";
    let mut command = object!({"operation":"trusted_builder","arguments":input,"profile_id":profile.profile_id,"trust_project":true});
    if let Some(review) = &reviewed_yaml {
        command["operation"] = "build_reviewed_named_yaml".into();
        command["named_yaml"] = review.provenance();
    }
    if let Some(review) = &reviewed_codec {
        command["operation"] = "build_reviewed_named_codec".into();
        command["named_codec"] = review.provenance();
    }
    if args[1] == "build-trusted-results" {
        command["arguments"]["result_reporting"] = "TRUSTED_PYTHON_V1".into();
    }
    if let Some(receipt) = store.construction_outcome(construction_intent, &command)? {
        if let Some(review) = &reviewed_codec {
            return review.report(&receipt, &profile);
        }
        if reviewed_yaml.is_some() {
            return Ok(receipt);
        }
        return Ok(
            object!({"definition":receipt["definition"],"source_map":receipt["source_map"],
            "implementation_identity":receipt["implementation_identity"],"implementation_descriptor":receipt["implementation_descriptor"],
            "construction_status":receipt["construction_status"],"validation":receipt["validation"],"execution_authorized":false,
            "process_result":{"receipt":receipt["process_receipt"],"exit_code":receipt["process_receipt"]["observed_exit"]["exit_code"],
                "quiescent":true,"replayed":true,"log_hex":null},"receipt":receipt,"replayed":true}),
        );
    }
    let source_policy = capture_policy::record(&profile)?;
    if source_policy["record_id"] != input["capture_policy_id"] {
        return Err(Error("CAPTURE_POLICY_NOT_AUTHORIZED"));
    }
    store.register_source_capture_policy(
        &store.stamp(),
        "command:r128:00000000000000000000000000000001",
        &source_policy,
    )?;
    let source_bytes = match (&reviewed_yaml, &reviewed_codec) {
        (Some(review), _) => review.python_bytes(),
        (_, Some(review)) => &review.source,
        _ => &read(
            text("source_path")?,
            flow_store::source_capture_budget(&profile)?,
        )?,
    };
    let captured = CapturedSource::capture(
        source_bytes,
        "python",
        text("capture_policy_id")?,
        profile.limits,
        flow_store::source_capture_budget(&profile)?,
    )?;
    let source_id = captured.record()["record_id"].clone();
    let utf8_middle = if args[1] == "invalid-source-map-controls" {
        captured
            .bytes()
            .iter()
            .position(|byte| *byte >= 128)
            .map(|offset| offset + 1)
    } else {
        None
    };
    let environment = if let Some(review) = &reviewed_codec {
        review.environment.clone()
    } else if let Some(review) = &reviewed_yaml {
        review.environment().clone()
    } else if args[1].starts_with("semantic-identity-") {
        python_builder::environment_for_source(
            Path::new(text("interpreter")?),
            &profile,
            std::str::from_utf8(captured.bytes()).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?,
        )?
    } else {
        python_builder::environment_record(Path::new(text("interpreter")?), &profile)?
    };
    let policy = execution_policy::record(&profile)?;
    store.register_task_execution_policy(
        &store.stamp(),
        "command:r128:88888888888888888888888888888888",
        &policy,
    )?;
    let mut capture = store.prepare_source_capture(
        &store.stamp(),
        "command:r128:11111111111111111111111111111111",
        captured,
    )?;
    capture.install()?;
    capture.commit()?;
    store.register_environment(
        &store.stamp(),
        "command:r128:22222222222222222222222222222222",
        &environment,
    )?;
    let scope =
        object!({"source_snapshot_ids":[source_id],"environment_id":environment["record_id"]});
    let approval = store.approve_trusted_compile(
        &store.stamp(),
        "command:r128:33333333333333333333333333333333",
        &scope,
    )?;
    let approval_id = approval["record"]["record_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let owner = store.stamp();
    let binding = Binding {
        channel_id: event("channel")?,
        incarnation: owner.incarnation,
        owner_generation: u64::try_from(owner.generation).map_err(|_| Error("STALE_OWNER"))?,
        run_id: event("run")?,
        attempt_id: event("attempt")?,
        segment_id: event("segment")?,
        task_path: "builder/probe".into(),
    };
    let request = python_builder::request(
        Path::new(text("interpreter")?),
        Path::new(text("cwd")?),
        &binding,
        &profile,
        &object!({"source_id":source_id,"environment_id":environment["record_id"],"approval_id":approval_id,"policy_id":policy["record_id"]}),
    )?;
    let launch_intent = "command:r128:44444444444444444444444444444444";
    store.begin_construction(&store.stamp(),construction_intent,&command,&object!({"source_id":source_id,
            "environment_id":environment["record_id"],"approval_id":approval_id,"policy_id":policy["record_id"],
        "launch_id":launch_intent,"launch_request_digest":identity::blob_digest(&identity::canonical(&request,profile.limits)?)}))?;
    let launch = store.begin_launch(launch_intent, &request)?;
    let mut gate = GatedChild::spawn(
        &std::env::current_exe().map_err(|_| Error("EXECUTABLE_IO"))?,
        &launch,
        &request,
        &profile,
    )?;
    store.register_launch(&launch, gate.process())?;
    if args[1] == "before-permission" {
        pause("REGISTERED", gate.process(), gate.launcher_pid())?;
    }
    gate.release(store.permit_launch(&launch)?)?;
    let session = BuilderSession::connect(gate, &profile)?;
    if args[1] == "before-compile" {
        pause("BUILDER_WAITING", session.process(), session.launcher_pid())?;
    }
    let result = session
        .compile(
            store.compile_authorization(approval_id, &scope)?,
            &scope,
            policy["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
            &profile,
        )
        .map_err(|failure| failure.error())?;
    let observed = result.observe(&mut store, &launch)?;
    if let Some(review) = reviewed_codec {
        let proposal = review.proposal(observed.proposal(), &profile)?;
        store.commit_construction(&store.stamp(), construction_intent, &proposal)?;
        let retained = store
            .construction_outcome(construction_intent, &command)?
            .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
        return review.report(&retained, &profile);
    }
    if let Some(review) = reviewed_yaml {
        let proposal = review.proposal(observed.proposal(), &profile)?;
        return store.commit_construction(&store.stamp(), construction_intent, &proposal);
    }
    if args[1].starts_with("semantic-identity-") {
        // Actual current supervised builder output; no forged worker response.
        // The parent observes authoritative tables at both pauses while this
        // owner remains live. Every rejection must leave this preimage intact.
        pause("SEMANTIC_CONTROLS_READY", &Value::Null, 0)?;
        let original = observed.proposal();
        let encoding_forgery = args[1] == "semantic-identity-encoding-cookie";
        if encoding_forgery {
            if original["implementation_descriptor"]["kind"] != "PYTHON_PREPARED_AST_V1" {
                return Err(Error("CONTROL_REQUIRES_EXACT_FALLBACK"));
            }
        } else if !flow_model::prepared_identity::is_semantic(
            &original["implementation_descriptor"],
        ) {
            return Err(Error("CONTROL_REQUIRES_SEMANTIC_DESCRIPTOR"));
        }
        let mut errors = serde_json::Map::new();
        let cases: &[&str] = if encoding_forgery {
            &["encoding-cookie"]
        } else if args[1] == "semantic-identity-missing-capability" {
            &["missing-capability"]
        } else {
            &[
                "mode",
                "missing-version",
                "null-version",
                "bool-version",
                "unknown-version",
                "member",
                "manifest",
                "interpreter",
                "unknown-callable",
                "alias-callable",
            ]
        };
        for case in cases {
            let mut invalid = original.clone();
            let descriptor = &mut invalid["implementation_descriptor"];
            match *case {
                "encoding-cookie" => {
                    let path = std::env::var("RF_ENCODING_FORGED_DESCRIPTOR")
                        .map_err(|_| Error("ARGUMENTS"))?;
                    *descriptor = json::parse(&read(&path, profile.limits.bytes)?, profile.limits)?;
                    descriptor["interpreter_identity"] =
                        original["implementation_descriptor"]["interpreter_identity"].clone();
                }
                "mode" => descriptor["kind"] = "PYTHON_PREPARED_MODULE_CLOSURE_V9".into(),
                "missing-version" => {
                    descriptor.as_object_mut().unwrap().remove("version");
                }
                "null-version" => descriptor["version"] = Value::Null,
                "bool-version" => descriptor["version"] = true.into(),
                "unknown-version" => descriptor["version"] = 99.into(),
                "member" => descriptor["callables"][0]["module"] = "other".into(),
                "manifest" => {
                    descriptor["closure_digest"] = format!("sha256:{}", "0".repeat(64)).into()
                }
                "interpreter" => {
                    descriptor["interpreter_identity"] =
                        format!("fingerprint:sha256:{}", "0".repeat(64)).into()
                }
                _ => (),
            }
            let fingerprint = identity::content_id("fingerprint", descriptor, profile.limits)?;
            invalid["implementation_identity"] = fingerprint.clone().into();
            for task in invalid["definition"]["payload"]["tasks"]
                .as_array_mut()
                .unwrap()
            {
                task["implementation"]["source_identity"] = fingerprint.clone().into();
                task["dependency_contract"]["code_ids"] = object!([fingerprint]);
            }
            if matches!(*case, "unknown-callable" | "alias-callable") {
                invalid["definition"]["payload"]["tasks"][0]["implementation"]["qualname"] =
                    if *case == "unknown-callable" {
                        "missing.__wrapped__"
                    } else {
                        "a_seed"
                    }
                    .into();
            }
            invalid["definition"]["record_id"] = identity::content_id(
                "definition",
                &invalid["definition"]["payload"],
                profile.limits,
            )?
            .into();
            let error = store
                .commit_construction(&store.stamp(), construction_intent, &invalid)
                .err()
                .ok_or(Error("INVALID_CONTROL_ACCEPTED"))?;
            errors.insert((*case).into(), error.0.into());
        }
        pause("SEMANTIC_CONTROLS_REFUSED", &Value::Null, 0)?;
        return Ok(object!({"stage":"LATE_NATIVE_STORE_IDENTITY", "errors":errors}));
    }
    if args[1] == "invalid-source-map-controls" {
        // Start at the real late Store boundary, after an actual supervised
        // candidate, successful exit and native geometry validation.
        pause("SOURCE_MAP_VALIDATED", &Value::Null, 0)?;
        let proposal = observed.proposal();
        let mut errors = serde_json::Map::new();
        for case in [
            "primitive",
            "late_pointer",
            "late_span",
            "utf8_middle",
            "false_line",
            "false_column",
            "duplicate_source",
            "unlisted_source",
            "root_mismatch",
        ] {
            let mut invalid = proposal.clone();
            let map = &mut invalid["source_map"];
            if case == "primitive" {
                *map = Value::Null;
            } else {
                let entries = map["payload"]["entries"]
                    .as_array_mut()
                    .ok_or(Error("INVALID_RECORD"))?;
                let mut late = entries.last().ok_or(Error("INVALID_RECORD"))?.clone();
                match case {
                    "late_pointer" => late["semantic_pointer"] = "/tasks/99999".into(),
                    "late_span" => late["span"]["byte_end"] = "99999999".into(),
                    "utf8_middle" => {
                        let offset = utf8_middle.ok_or(Error("INVALID_ARGUMENTS"))?;
                        late["span"]["byte_start"] = offset.to_string().into();
                    }
                    "false_line" => late["span"]["line"] = "999".into(),
                    "false_column" => late["span"]["column"] = "999".into(),
                    _ => (),
                }
                entries.push(late);
                let sources = map["payload"]["source_snapshot_ids"]
                    .as_array_mut()
                    .ok_or(Error("INVALID_RECORD"))?;
                if case == "duplicate_source" {
                    sources.push(sources[0].clone());
                }
                if case == "unlisted_source" {
                    sources.push(format!("source_snapshot:sha256:{}", "f".repeat(64)).into());
                }
                if case == "root_mismatch" {
                    sources[0] = format!("source_snapshot:sha256:{}", "f".repeat(64)).into();
                }
                map["record_id"] =
                    identity::content_id("source_map", &map["payload"], profile.limits)?.into();
            }
            let error = store
                .commit_construction(&store.stamp(), construction_intent, &invalid)
                .err()
                .ok_or(Error("INVALID_CONTROL_ACCEPTED"))?;
            errors.insert(case.into(), error.0.into());
        }
        pause("SOURCE_MAP_CONTROLS_REFUSED", &Value::Null, 0)?;
        return Ok(object!({"stage":"LATE_NATIVE_STORE_SOURCE_MAP","errors":errors}));
    }
    if args[1] == "invalid-configuration-proof" {
        let mut invalid = observed.proposal().clone();
        let proofs = invalid["configuration_resolutions"]
            .as_object_mut()
            .ok_or(Error("CONFIGURATION_PROOF_REQUIRED"))?;
        let proof = proofs
            .values_mut()
            .next()
            .ok_or(Error("CONFIGURATION_PROOF_REQUIRED"))?;
        proof["resolution"]["leaves"]["/count"]["origin"]["source_id"] = "forged:origin".into();
        return store.commit_construction(&store.stamp(), construction_intent, &invalid);
    }
    if args[1] == "invalid-group-proposal" {
        let mut invalid = observed.proposal().clone();
        invalid["definition"]["payload"]["tasks"][0]["implementation"]["environment_id"] =
            format!("environment:sha256:{}", "f".repeat(64)).into();
        invalid["definition"]["record_id"] = identity::content_id(
            "definition",
            &invalid["definition"]["payload"],
            profile.limits,
        )?
        .into();
        return store.commit_construction(&store.stamp(), construction_intent, &invalid);
    }
    if args[1] == "before-construction-commit" {
        pause("CONSTRUCTION_VALIDATED", &Value::Null, 0)?;
    }
    let proposal = observed.proposal().clone();
    let mut result = observed.commit(&mut store, construction_intent)?;
    if args[1] == "configuration-omission-repeat" {
        let mut omitted = proposal.clone();
        omitted
            .as_object_mut()
            .ok_or(Error("INVALID_CONSTRUCTION_PROPOSAL"))?
            .remove("configuration_resolutions")
            .ok_or(Error("CONFIGURATION_PROOF_REQUIRED"))?;
        result["conflicting_configuration_repeat_error"] = store
            .commit_construction(&store.stamp(), construction_intent, &omitted)
            .err()
            .ok_or(Error("UNEXPECTED_GROUP_COMMIT"))?
            .0
            .into();
    }
    if args[1] == "repeat-construction-commit" {
        result["repeat_receipt"] =
            store.commit_construction(&store.stamp(), construction_intent, &proposal)?;
        let mut different = proposal;
        different["implementation_descriptor"]["ast_digest"] =
            format!("sha256:{}", "0".repeat(64)).into();
        result["conflicting_repeat_error"] = store
            .commit_construction(&store.stamp(), construction_intent, &different)
            .err()
            .ok_or(Error("UNEXPECTED_GROUP_COMMIT"))?
            .0
            .into();
    }
    if args[1] == "after-construction-commit" {
        pause("CONSTRUCTION_COMMITTED", &Value::Null, 0)?;
    }
    Ok(result)
}
fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("__native_gate") {
        std::process::exit(supervisor::gate_entry().unwrap_or(125));
    }
    match run(&args) {
        Ok(result) => println!("{result}"),
        Err(error) => {
            eprintln!("{}", error.0);
            std::process::exit(1)
        }
    }
}
