//! Private check-only consumer of the trusted sparse planner fixture export.
use super::{Error, Graph, Invocation, Path, Plan, entry_for};
use flow_model::{
    Limits, environment,
    identity::{blob_digest, canonical, content_id},
    partition::PartitionSelection,
    profile::OperationalProfile,
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::Snapshot;
use serde_json::{Value, json};
use std::{
    io::Write,
    process::{Command, Stdio},
};

const LOADER: &str =
    include_str!("../../../../../../tests/fixtures/partitions/mapped_loader_probe.py");
const AUTHORING: &str = include_str!("../../../../../../python/flow_sdk/authoring.py");
const RESOURCE: &str = "fixture-business-sink";
const INPUT: Error = Error("MAPPED_NATIVE_INPUT_MISMATCH");
const ENTRY: Error = Error("MAPPED_NATIVE_ENTRY_MISMATCH");
const SCOPE: Error = Error("MAPPED_NATIVE_SCOPE_MISMATCH");

fn text(value: &Value) -> Result<&str, Error> {
    value.as_str().ok_or(Error("MAPPED_NATIVE_FIXTURE_INVALID"))
}

fn digest(domain: &str, value: &Value, limits: Limits) -> Result<String, Error> {
    let mut preimage = domain.as_bytes().to_vec();
    preimage.push(0);
    preimage.extend(canonical(value, limits)?);
    Ok(blob_digest(&preimage))
}

fn check_loader(python: &Path, request: &Value) -> Result<Value, Error> {
    let refused = Error("MAPPED_NATIVE_LOADER_REFUSED");
    let mut child = Command::new(python)
        .env_clear()
        .args(["-I", "-S", "-c", LOADER, "check"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|_| refused)?;
    let written = child
        .stdin
        .take()
        .ok_or(refused)?
        .write_all(request.to_string().as_bytes());
    let reply = child.wait_with_output().map_err(|_| refused)?;
    if written.is_err() || !reply.status.success() {
        return Err(refused);
    }
    serde_json::from_slice(&reply.stdout).map_err(|_| refused)
}

/// The proposed admission input remains separate from the checked bytes. The
/// latter are suitable for exact comparison, not a grant or a dedup decision.
#[derive(Debug)]
struct CheckedMappedEntry {
    invocation: Invocation,
    admission_input: Vec<u8>,
}

/// `reviewed` comes only from the test-only workspace producer; the consumer
/// independently reads the accepted receipt/result and observes the launcher.
/// Only that producer can authenticate the construction and replay its cut.
fn prepare(
    profile: &OperationalProfile,
    workspace: &Snapshot<'_>,
    reviewed: &Value,
    source: &str,
    python: &Path,
    destination: &WriteSet,
    proposed: Option<&Invocation>,
) -> Result<CheckedMappedEntry, Error> {
    let limits = profile.limits;
    let pins_bytes = text(&reviewed["pins"])?.as_bytes();
    let pins = flow_model::json::parse(pins_bytes, limits)?;
    let summary = workspace.summary()?;
    let [node] = pins["invocations"].as_array().ok_or(INPUT)?.as_slice() else {
        return Err(INPUT);
    };
    let [x, y] = node["asset_inputs"].as_array().ok_or(INPUT)?.as_slice() else {
        return Err(INPUT);
    };
    let [row] = x["selection"]["slices"].as_array().ok_or(INPUT)?.as_slice() else {
        return Err(INPUT);
    };
    let input = &reviewed["input"];
    if canonical(&pins, limits)? != pins_bytes
        || pins["format"] != "rustflow/exact-port-pins/v1"
        || pins["namespace"] != summary["workspace_id"]
        || pins["cut"] != summary["last_sequence"]
        || node["invocation"] != reviewed["workspace_invocation"]
        || node["asset_outputs"] != json!([])
        || x["port"]["name"] != "x"
        || y["port"]["name"] != "y"
        || y["selection"] != json!({"state":"no_dependencies"})
        || x["selection"]["state"] != "required"
        || row["evidence"]["state"] != "accepted"
        || input["port"] != x["port"]
        || input["upstream"] != x["upstream"]
        || input["slice"] != row["slice"]
        || input["pin"] != row["evidence"]["pin"]
    {
        return Err(INPUT);
    }

    let target = PartitionSelection::parse(&reviewed["target"], limits)?;
    // Independent, finite consumer configuration: this task and target in
    // the fixture's workspace map to one resource in native coordination.
    if target.member_index() != 0
        || x["mapping"]["anchors"] != json!([target])
        || reviewed["writes"] != json!({"namespace": summary["workspace_id"], "resource":RESOURCE})
        || destination.namespace().as_str() != super::super::NAMESPACE
        || destination.scopes() != [WriteScope::Resource(StableKey::new(RESOURCE)?)]
    {
        return Err(SCOPE);
    }

    let command = text(&input["pin"]["commit"])?;
    let materialization = workspace.asset_record(text(&input["pin"]["materialization_id"])?)?;
    let materialized = &materialization["record"]["payload"];
    let receipt = workspace.task_completion(command)?.ok_or(INPUT)?;
    let producer = &input["upstream"];
    let output = &receipt["outputs"][text(&producer["name"])?];
    let result = &output["result"];
    let payload = &result["payload"];
    let value_bytes = canonical(&payload["value"], limits)?;
    if materialized["producer_command_id"] != command
        || materialized["asset_key_id"] != input["slice"]["asset_key_id"]
        || materialized["asset_binding_id"] != input["binding"]
        || materialized["definition_id"] != producer["owner"]["definition_id"]
        || materialized["result_id"] != result["record_id"]
        || receipt["command"]["arguments"]["partition"] != input["slice"]["partition"]
        || receipt["command"]["arguments"]["task_path"] != producer["owner"]["task_path"]
        || receipt["execution"] != "SUCCEEDED"
        || output["presence"] != "PRESENT"
        || payload["codec"] != "json"
        || payload["codec_version"] != "1"
        || input["result_id"] != result["record_id"]
        || input["receipt_digest"] != blob_digest(&canonical(&receipt, limits)?)
        || input["value_digest"] != blob_digest(&value_bytes)
        || text(&reviewed["value_bytes"])?.as_bytes() != value_bytes
        || payload["value"]["tag"] != "text"
    {
        return Err(INPUT);
    }
    let value = text(&payload["value"]["value"])?;

    let executable = &reviewed["executable"];
    let callable = &executable["callable"];
    if executable["owner"] != node["owner"]
        || executable["owner"]["definition_id"] != node["invocation"]["revision"]
        || executable["owner"]["task_path"] != "down"
        || node["invocation"]["task"] != "down"
        || blob_digest(source.as_bytes()) != executable["source"]
        || callable != &json!({"module":"rustflow_captured","qualname":"down.__wrapped__"})
        || executable["outputs"]
            != json!([{"name":"result","optional":false,"codec":"json",
            "codec_version":"1","schema_id":null,"managed":true}])
    {
        return Err(ENTRY);
    }
    let observed = &reviewed["observation"];
    environment::match_selection(
        &executable["environment"],
        &environment::Selection {
            interpreter_identity: &content_id("fingerprint", observed, limits)?,
            interpreter_digest: text(&observed["image"])?,
            abi: text(&observed["abi"])?,
            profile_id: &profile.profile_id,
        },
        limits,
    )?;
    let authoring_digest = blob_digest(AUTHORING.as_bytes());
    if !executable["environment"]["payload"]["dependency_files"]
        .as_array()
        .ok_or(ENTRY)?
        .contains(&json!({
            "path":"builtin:flow_sdk/authoring.py",
            "digest":authoring_digest,
            "size_bytes":AUTHORING.len().to_string(),
            "role":"TRUSTED_BOOTSTRAP",
        }))
    {
        return Err(Error("MAPPED_NATIVE_SDK_MISMATCH"));
    }

    let native_plan = Plan::read(
        json!({"version":1,"source":source,"tasks":[{"name":"down","inputs":{}}]})
            .to_string()
            .as_bytes(),
    )
    .map_err(|_| ENTRY)?;
    let loader = json!({
        "probe": blob_digest(LOADER.as_bytes()),
        "ordinary_plan": native_plan.digest().map_err(|_| ENTRY)?,
        "reviewed": executable,
    });
    let revision = digest("rustflow/private-mapped-loader/v1", &loader, limits)?;
    let graph = Graph::build(&native_plan, revision).map_err(|_| ENTRY)?;
    let entry = entry_for(&graph, "down")?;
    let binding = json!({
        "base_inputs":entry.invocation.inputs,
        "workspace_plan":reviewed["workspace_plan"],
        "target":target,
        "pins_digest":blob_digest(pins_bytes),
        "accepted_input":input
    });
    let mut invocation = entry.invocation.clone();
    invocation.inputs = digest("rustflow/private-mapped-inputs/v1", &binding, limits)?;
    if !invocation.is_valid() || proposed.is_some_and(|candidate| candidate != &invocation) {
        return Err(ENTRY);
    }

    let actual = check_loader(
        python,
        &json!({
            "source":entry.source,
            "source_digest":executable["source"],
            "module":callable["module"],
            "qualname":callable["qualname"],
            "observation":observed,
            "authoring":AUTHORING,
            "authoring_digest":authoring_digest,
            "inputs":{"x":[value],"y":[]}
        }),
    )?;
    if &actual != callable {
        return Err(ENTRY);
    }
    let admission_input = canonical(
        &json!({
            "format":"rustflow/private-mapped-admission-input/v1",
            "invocation":invocation,
            "loader":loader,
            "binding":binding,
            "pins":pins,
            "destination":{"namespace":destination.namespace().as_str(),"resource":RESOURCE},
        }),
        limits,
    )?;
    Ok(CheckedMappedEntry {
        invocation,
        admission_input,
    })
}

#[test]
#[ignore = "requires the exported sparse mapped workspace and two isolated CPython interpreters"]
fn mapped_native_loader_checks_retained_origin_and_exact_accepted_input() {
    let root = std::path::PathBuf::from(std::env::var_os("RF_MAPPED_ORIGIN_FIXTURE").unwrap());
    let python = std::path::PathBuf::from(std::env::var_os("RF_MAPPED_ORIGIN_PYTHON").unwrap());
    let wrong_python =
        std::path::PathBuf::from(std::env::var_os("RF_MAPPED_ORIGIN_WRONG_PYTHON").unwrap());
    let profile = flow_model::profile::parse(
        include_bytes!("../../../../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let reviewed = flow_model::json::parse(
        &std::fs::read(root.join("mapped-origin-test.json")).unwrap(),
        profile.limits,
    )
    .unwrap();
    let sha = text(&reviewed["executable"]["source"])
        .unwrap()
        .strip_prefix("sha256:")
        .unwrap();
    assert!(flow_model::native_task::valid_digest(
        text(&reviewed["executable"]["source"]).unwrap()
    ));
    let source = std::fs::read_to_string(root.join(format!("source-{sha}.utf8"))).unwrap();
    let scope = |namespace, resource| {
        WriteSet::new(
            StableKey::new(namespace).unwrap(),
            &[WriteScope::Resource(StableKey::new(resource).unwrap())],
        )
        .unwrap()
    };
    let destination = scope(super::super::NAMESPACE, RESOURCE);
    let before = Snapshot::open(&root, &profile).unwrap().summary().unwrap();
    let consume = |reviewed: &Value,
                   source: &str,
                   python: &Path,
                   destination: &WriteSet,
                   proposed: Option<&Invocation>| {
        // Each independent check reopens the retained cut. Do not spend a
        // single read snapshot's deadline on unrelated Python probes.
        let workspace = Snapshot::open(&root, &profile)?;
        prepare(
            &profile,
            &workspace,
            reviewed,
            source,
            python,
            destination,
            proposed,
        )
    };
    let exact = consume(&reviewed, &source, &python, &destination, None).unwrap();
    let replay = consume(
        &reviewed,
        &source,
        &python,
        &destination,
        Some(&exact.invocation),
    )
    .unwrap();
    assert_eq!(exact.admission_input, replay.admission_input);
    assert_ne!(
        exact.invocation.id.revision,
        reviewed["workspace_invocation"]["revision"]
    );
    let receipt = Snapshot::open(&root, &profile)
        .unwrap()
        .task_completion(text(&reviewed["input"]["pin"]["commit"]).unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        receipt["outputs"]["other"]["result"]["payload"]["value"],
        receipt["outputs"]["result"]["result"]["payload"]["value"],
        "the cross-port control substitutes a real sibling with the same value"
    );
    for (path, substitute, expected) in [
        ("/input/port/name", json!("y"), INPUT),
        ("/input/upstream/name", json!("result"), INPUT),
        (
            "/input/receipt_digest",
            json!(blob_digest(b"changed receipt")),
            INPUT,
        ),
        ("/input/result_id", json!("result:wrong"), INPUT),
        (
            "/value_bytes",
            json!(text(&reviewed["value_bytes"]).unwrap().replace('x', "z")),
            INPUT,
        ),
        ("/writes/resource", json!("other-sink"), SCOPE),
        ("/executable/callable/qualname", json!("up"), ENTRY),
    ] {
        let mut changed = reviewed.clone();
        *changed.pointer_mut(path).unwrap() = substitute;
        assert_eq!(
            consume(&changed, &source, &python, &destination, None).unwrap_err(),
            expected,
            "{path}"
        );
    }
    let mut wrong = exact.invocation.clone();
    wrong.id.revision = blob_digest(b"an ordinary native loader revision");
    wrong.definition = wrong.id.revision.clone();
    assert!(wrong.is_valid());
    assert_eq!(
        consume(&reviewed, &source, &python, &destination, Some(&wrong)).unwrap_err(),
        ENTRY
    );
    assert_eq!(
        consume(
            &reviewed,
            &format!("{source}\n"),
            &python,
            &destination,
            None
        )
        .unwrap_err(),
        ENTRY
    );
    assert_eq!(
        consume(&reviewed, &source, &wrong_python, &destination, None).unwrap_err(),
        Error("MAPPED_NATIVE_LOADER_REFUSED")
    );
    // Probe the actual callable check, not only the Rust source digest guard:
    // even matching bytes and source pin cannot load the wrong signature.
    let wrong_source = source.replace("down(x, y,", "down(x, z,");
    assert_ne!(wrong_source, source);
    let mut wrong_signature = reviewed.clone();
    wrong_signature["executable"]["source"] = blob_digest(wrong_source.as_bytes()).into();
    assert_eq!(
        consume(&wrong_signature, &wrong_source, &python, &destination, None).unwrap_err(),
        Error("MAPPED_NATIVE_LOADER_REFUSED")
    );
    for wrong in [
        scope("other-native-namespace", RESOURCE),
        scope(super::super::NAMESPACE, "other-sink"),
    ] {
        assert_eq!(
            consume(&reviewed, &source, &python, &wrong, None).unwrap_err(),
            SCOPE
        );
    }
    assert_eq!(
        Snapshot::open(&root, &profile).unwrap().summary().unwrap(),
        before
    );
    // Opt-in handoff to the SQLite storage probe. Export the original checked
    // bytes, not a second serialization of the pin or an admission grant.
    if let Some(path) = std::env::var_os("RF_MAPPED_ORIGIN_CHECKED_INPUT") {
        std::fs::write(path, exact.admission_input).unwrap();
    }
}
