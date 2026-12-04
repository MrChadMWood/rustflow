#![cfg(target_os = "linux")]

use serde_json::{Value, json};
use std::{
    env, fs,
    io::Write,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
};

const SOURCE: &str = include_str!("fixtures/semantic_yield.py");
const CANDIDATE: &str = "--semantic-yield-candidate";

fn fixture() -> (PathBuf, PathBuf) {
    let python = PathBuf::from(env::var_os("P07_PYTHON").expect("P07_PYTHON"));
    let root = fs::canonicalize(env::var_os("P07_ROOT").expect("P07_ROOT")).unwrap();
    assert!(python.is_absolute());
    (python, root)
}

fn directory(root: &Path, name: &str) -> PathBuf {
    let dir = root.join(name);
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    fs::DirBuilder::new()
        .mode(0o700)
        .create(dir.join("cas"))
        .unwrap();
    dir
}

fn call(command: &mut Command, bytes: &[u8]) -> Output {
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut pipe = child.stdin.take().unwrap();
    // Some pre-admission rejections can exit without reading the plan.
    if let Err(error) = pipe.write_all(bytes) {
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
    }
    drop(pipe);
    child.wait_with_output().unwrap()
}

fn authored(python: &Path, dir: &Path) -> Value {
    let source = SOURCE.replace(
        "\"FIXTURE_ROOT\"",
        &json!(dir.to_str().unwrap()).to_string(),
    );
    let output = call(
        Command::new(python).args([
            "-I",
            "-B",
            "-c",
            "import json, sys; from flow_sdk.local import _semantic_yield_plan; \
             print(json.dumps(_semantic_yield_plan(sys.stdin.read())))",
        ]),
        source.as_bytes(),
    );
    assert!(output.status.success(), "{output:?}");
    let plan: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(plan["source"], source);
    assert_eq!(plan["tasks"][0]["semantic_yield"], "bytes_v1");
    assert!(!dir.join("trace").exists(), "authoring executed source");
    plan
}

fn engine(python: &Path, dir: &Path, plan: &Value, candidate: bool, postgres: bool) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_flow-local"));
    command.arg("materialize");
    if candidate {
        command.arg(CANDIDATE);
    }
    if postgres {
        command
            .arg("--postgres")
            .env_remove("RUSTFLOW_POSTGRES_DSN");
    } else {
        command.arg("--db").arg(dir.join("tasks.sqlite"));
    }
    command
        .arg("--artifact-root")
        .arg(dir.join("cas"))
        .arg("--python")
        .arg(python)
        .args(["--workers", "1"]);
    call(&mut command, &serde_json::to_vec(plan).unwrap())
}

fn refused(dir: &Path, output: Output) {
    assert!(!output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(!dir.join("tasks.sqlite").exists());
    assert!(!dir.join("trace").exists());
    assert_eq!(fs::read_dir(dir.join("cas")).unwrap().count(), 0);
}

#[cfg(not(feature = "sqlite-semantic-yield-candidate"))]
#[test]
#[ignore = "requires P07_PYTHON (isolated source SDK) and P07_ROOT (fresh private disk directory)"]
fn default_engine_refuses_semantic_yield() {
    let (python, root) = fixture();
    let dir = directory(&root, "default");
    let plan = authored(&python, &dir);
    refused(&dir, engine(&python, &dir, &plan, false, false));
    refused(&dir, engine(&python, &dir, &plan, true, false));
}

#[cfg(feature = "sqlite-semantic-yield-candidate")]
#[test]
#[ignore = "requires P07_PYTHON (isolated source SDK) and P07_ROOT (fresh private disk directory)"]
fn candidate_refuses_unbound_or_default_execution() {
    let (python, root) = fixture();
    let dir = directory(&root, "refusals");
    let mut plan = authored(&python, &dir);
    refused(&dir, engine(&python, &dir, &plan, false, false));
    refused(&dir, engine(&python, &dir, &plan, true, true));

    let source = plan["source"].as_str().unwrap().to_owned();
    let ordinary_generator = source.replace(", semantic_yield=\"bytes_v1\"", "");
    // Attempt to misrepresent source declarations or admitted slots.
    plan["source"] = json!(ordinary_generator);
    refused(&dir, engine(&python, &dir, &plan, true, false));
    plan["source"] = json!(source);
    plan["tasks"][0]["assets"] = json!(["ns:a", "ns:c"]);
    refused(&dir, engine(&python, &dir, &plan, true, false));
    plan["tasks"][0]["assets"] = json!(["ns:a", "ns:b"]);
    plan["tasks"][0]
        .as_object_mut()
        .unwrap()
        .remove("semantic_yield");
    refused(&dir, engine(&python, &dir, &plan, false, false));
    plan["source"] = json!(ordinary_generator);
    refused(&dir, engine(&python, &dir, &plan, false, false));

    // Isolate the worker's own check, independently of the native verifier.
    let frame = json!({
        "version": 1, "source": source, "task": "producer", "inputs": {},
        "artifacts": true, "materialization_assets": ["ns:a", "ns:c"],
    });
    let output = call(
        Command::new(&python).args(["-I", "-B", "-m", "flow_sdk._local_worker"]),
        &serde_json::to_vec(&frame).unwrap(),
    );
    assert_eq!(output.status.code(), Some(2));
    refused(&dir, output);
}

#[cfg(feature = "sqlite-semantic-yield-candidate")]
#[test]
#[ignore = "requires P07_PYTHON (isolated source SDK) and P07_ROOT (fresh private disk directory)"]
fn only_complete_normal_exhaustion_publishes_the_batch() {
    use flow_model::native_task::{OutcomeStatus, TaskCommands};
    use flow_store::{
        native_artifacts::LocalArtifacts,
        native_task::{
            SqliteTaskStore,
            local_preview::{MAX_ARTIFACT_BYTES, NAMESPACE, failed_outcome},
            preview_materialization::{PreviewMaterialization, RUN},
        },
    };
    use std::{
        collections::{BTreeMap, BTreeSet},
        time::{Duration, Instant},
    };

    let (python, root) = fixture();
    let entered = "producer entered";
    let provisional = "nothing accepted before terminal";
    for (mode, trace) in [
        (
            "raises",
            vec![entered, provisional, "raise after both yields"],
        ),
        ("duplicate", vec![entered]),
        ("unknown", vec![entered]),
        ("wrong_type", vec![entered]),
        ("wrong_shape", vec![entered]),
        ("overflow", vec![entered]),
        (
            "incomplete",
            vec![entered, provisional, "normally exhausted"],
        ),
        (
            "success",
            vec![entered, provisional, "normally exhausted", "follower ran"],
        ),
    ] {
        let dir = directory(&root, mode);
        let plan = authored(&python, &dir);
        let output = engine(&python, &dir, &plan, true, false);
        let success = mode == "success";
        assert_eq!(
            output.status.code(),
            Some(i32::from(!success)),
            "{mode}: {output:?}"
        );
        assert!(output.stderr.is_empty(), "{mode}: {output:?}");
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            report["downstream"]["follower"],
            if success {
                json!({"status": "succeeded", "value": false})
            } else {
                json!({"status": "blocked"})
            }
        );
        assert_eq!(
            fs::read_to_string(dir.join("trace"))
                .unwrap()
                .lines()
                .collect::<Vec<_>>(),
            trace,
            "{mode}"
        );

        let db = dir.join("tasks.sqlite");
        let cas_root = dir.join("cas");
        let reader = SqliteTaskStore::open_read_only(&db).unwrap();
        let cut = reader.read_accepted_catalog_run(RUN, &[]).unwrap();
        assert_eq!(cut.tasks.len(), if success { 2 } else { 1 });
        let parent = cut
            .tasks
            .iter()
            .find(|row| row.receipt.completion.fence.invocation.task == "producer")
            .unwrap();
        let completion = &parent.receipt.completion;
        let commit = &completion.commit;
        let publication = PreviewMaterialization::new_batch(
            "producer",
            &completion.fence.invocation.revision,
            &["ns:a".into(), "ns:b".into()],
        )
        .unwrap();
        assert_eq!(
            parent.attempts,
            [(
                completion.fence.attempt.clone(),
                if success {
                    "accepted success"
                } else {
                    "accepted failure"
                }
                .into()
            )]
        );
        assert_eq!(reader.lookup(commit).unwrap().unwrap(), parent.receipt);
        assert!(reader.checks(commit).unwrap().is_empty());
        assert_eq!(
            reader
                .pending_outcomes(10)
                .unwrap()
                .into_iter()
                .collect::<BTreeSet<_>>(),
            cut.tasks
                .iter()
                .map(|row| row.receipt.completion.commit.clone())
                .collect()
        );
        let materializations = reader.materializations(commit).unwrap();
        let bundle = reader.lookup_bundle(commit).unwrap();
        let downstream = publication.follower("follower");
        if !success {
            assert_eq!(completion.status, OutcomeStatus::Failed, "{mode}");
            assert_eq!(completion.outcome, failed_outcome());
            assert!(materializations.is_empty() && bundle.is_none(), "{mode}");
            for asset in publication.assets() {
                let report = reader.inspect_preview_materialization(asset).unwrap();
                assert_eq!(report.status, "failed");
                assert!(report.materialization.is_none() && report.materializations.is_none());
            }
            assert_eq!(
                fs::read_dir(cas_root.join(NAMESPACE)).unwrap().count(),
                0,
                "{mode}"
            );
            let mut writer = SqliteTaskStore::open(&db).unwrap();
            let worker = writer.register_worker("p07-readiness-control").unwrap();
            assert!(
                writer
                    .claim(&downstream.id, &worker, 35_000)
                    .unwrap()
                    .is_none()
            );
            continue;
        }

        assert_eq!(completion.status, OutcomeStatus::Succeeded);
        let bundle = bundle.unwrap();
        assert_eq!(bundle.outcome_digest(), completion.outcome);
        let cas = LocalArtifacts::open(&cas_root, NAMESPACE).unwrap();
        let mut references = BTreeMap::new();
        assert_eq!(materializations.len(), 2);
        for (asset, bytes) in [
            ("ns:a", vec![b'a']),
            ("ns:b", vec![b'b'; (MAX_ARTIFACT_BYTES - 1) as usize]),
        ] {
            let report = reader.inspect_preview_materialization(asset).unwrap();
            assert_eq!(report.status, "succeeded");
            let outputs = report.materializations.unwrap();
            assert_eq!(outputs.len(), 2);
            let row = materializations
                .iter()
                .find(|row| row.id == outputs[asset].id)
                .unwrap();
            assert_eq!(row.commit, *commit);
            assert_eq!(
                cas.read_verified(
                    &row.artifact,
                    MAX_ARTIFACT_BYTES,
                    Instant::now() + Duration::from_secs(5)
                )
                .unwrap(),
                bytes
            );
            references.insert(asset.to_owned(), row.artifact.clone());
        }
        assert_eq!(bundle, publication.bundle_batch(references).unwrap());
        let child = cut
            .tasks
            .iter()
            .find(|row| row.receipt.completion.fence.invocation == downstream.id)
            .unwrap();
        assert_eq!(child.receipt.completion.status, OutcomeStatus::Succeeded);
        assert_eq!(child.attempts.len(), 1);
    }
}
