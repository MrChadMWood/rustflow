//! Installed ingress contention plus an independently admitted native completion.
use super::{
    CORRECTION, Completed, LIMIT, NAMESPACE, ORIGINAL, STREAM, Scratch, cursor,
    durable_database_bytes, observe,
};
use flow_model::{
    identity::blob_digest,
    native_task::{
        Checkpoint, Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection,
        TaskCommands,
    },
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{CommandError, SqliteTaskStore},
};
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

#[test]
fn observed_source_checkpoint_race() {
    race(Path::new(env!("CARGO_BIN_EXE_flow-local")));
}

#[test]
#[ignore = "requires the independently verified wheel-installed flow-local executable"]
fn wheel_installed_observed_source_checkpoint_race() {
    let engine = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE")
            .expect("verified installed engine required"),
    );
    assert!(engine.is_absolute() && engine.ends_with("rflow/_bin/flow-local"));
    assert!(fs::symlink_metadata(&engine).unwrap().is_file());
    assert_ne!(
        engine.canonicalize().unwrap(),
        Path::new(env!("CARGO_BIN_EXE_flow-local"))
            .canonicalize()
            .unwrap()
    );
    race(&engine);
}

const STALE: &str = "flow-local: local worker completion refused by the native fence\n";
const CONFLICT: &str = "flow-local: native task coordination or inspection failed\n";
// A loser that waited out its SQLite busy limit behind the winner's
// transaction is the same refused contender, now named.
const BUSY: &str = "flow-local: STORE_BUSY: another connection held the SQLite store's lock for this command's whole busy limit (5000 ms, or the plan's exchange_ms budget on a renewal connection); the command did not complete and can be repeated once the other writer finishes\n";
const REPLAY_MISMATCH: &str =
    "flow-local: invalid or mismatched private inbox delivery configuration\n";
const SHORT_ROWS: &str = r#"[{"seq":1,"order":"A-17","quantity":2}]"#;
const LONG_ROWS: &str = r#"[{"seq":1,"order":"A-17","quantity":2},{"seq":3,"order":"A-17","quantity":3,"currency":"USD"}]"#;
const SUFFIX_ROWS: &str = r#"[{"seq":3,"order":"A-17","quantity":3,"currency":"USD"}]"#;

fn race(engine: &Path) {
    let parent = std::env::temp_dir().canonicalize().unwrap();
    let root = Scratch(parent.join(format!("rf-capture-race-{}", std::process::id())));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let db = root.0.join("native.sqlite");
    let cas = root.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let artifacts = LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    let head = store.checkpoint(STREAM).unwrap();
    assert_eq!(head, Checkpoint::default());

    // Both trusted descriptors come from real, independently pinned reads of
    // sealed versions at the same predecessor, not caller-invented output.
    let source = [root.0.join("short.json"), root.0.join("long.json")];
    fs::write(&source[0], ORIGINAL).unwrap();
    fs::write(&source[1], CORRECTION).unwrap();
    let original_pin = blob_digest(ORIGINAL);
    let long_pin = blob_digest(CORRECTION);
    let short = observe(&source[0], &original_pin, &head, 0, 1).unwrap();
    let long = observe(&source[1], &long_pin, &head, 0, 3).unwrap();
    assert_eq!(short.rows.as_deref(), Some(SHORT_ROWS));
    assert_eq!(long.rows.as_deref(), Some(LONG_ROWS));
    assert_ne!(short.capture.window, long.capture.window);
    assert_ne!(short.capture.schema, long.capture.schema);
    assert_eq!(
        short.capture.contract_digest(),
        long.capture.contract_digest(),
        "installed ingress uses one invocation/commit key per predecessor"
    );
    let descriptor =
        |observation: &Completed| super::descriptor(observation, &deployment, &db, &cas);
    let write = |name: &str, value: &Value| {
        let path = root.0.join(name);
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap()
            .write_all(&serde_json::to_vec(value).unwrap())
            .unwrap();
        path
    };
    let configs = [
        write("accept-short.json", &descriptor(&short)),
        write("accept-long.json", &descriptor(&long)),
    ];
    let call = |config: &Path| {
        Command::new(engine)
            .args(["operator-inbox-delivery", "capture"])
            .arg(config)
            .env_remove("PYTHONPATH")
            .current_dir(&root.0)
            .output()
            .unwrap()
    };

    // There is no supported pause after an installed claim at this key, nor
    // can two different proposals claim it. Hold a distinct, already-fenced
    // native attempt for the exact long observation at its completion boundary.
    let deadline = || Instant::now() + Duration::from_secs(5);
    let (held, bundle) = prepare_native(&mut store, &artifacts, &long);
    assert_eq!(store.checkpoint(STREAM).unwrap(), head);
    assert!(store.pending_outcomes(4).unwrap().is_empty());
    let start = Barrier::new(2);
    let results = thread::scope(|scope| {
        let peer = scope.spawn(|| {
            start.wait();
            call(&configs[1])
        });
        start.wait();
        [call(&configs[0]), peer.join().unwrap()]
    });
    let winner = match results.each_ref().map(|out| out.status.code()) {
        [Some(0), Some(2)] => 0,
        [Some(2), Some(0)] => 1,
        statuses => panic!("expected one installed winner: {statuses:?}, {results:?}"),
    };
    let loser = 1 - winner;
    // The process loser can hit the ingress revision check, invocation
    // conflict, retained-receipt mismatch or the winner's held lock,
    // depending on its interleaving.
    refused(&results[loser], &[STALE, CONFLICT, BUSY, REPLAY_MISMATCH]);
    let response = accepted(&results[winner]);
    let commit = response["commit"].as_str().unwrap();
    let winning_observation = [&short, &long][winner];
    let expected_head = Checkpoint {
        revision: 1,
        cursor: Some(cursor([1, 3][winner])),
    };
    assert_eq!(store.checkpoint(STREAM).unwrap(), expected_head);
    assert_eq!(store.pending_outcomes(4).unwrap(), [commit]);

    // The stale completion reaches the native predicate with an active fence
    // and verified bytes; it did not lose at submission or at the CLI read.
    store.renew(&held.fence, 60_000).unwrap();
    let unchanged = durable_database_bytes(&db);
    assert!(matches!(
        store.complete_local_capture_batch(
            &held,
            &bundle,
            &long.capture,
            &artifacts,
            LIMIT,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(durable_database_bytes(&db), unchanged);
    assert!(store.lookup(&held.commit).unwrap().is_none());
    assert!(store.materializations(&held.commit).unwrap().is_empty());

    // Reopen at the original commit; the metadata read needs neither source
    // nor CAS. If the short capture won, recover the suffix from the actual
    // persisted head before removing the source files.
    let suffix =
        (winner == 0).then(|| observe(&source[1], &long_pin, &expected_head, 1, 3).unwrap());
    for file in &source {
        fs::remove_file(file).unwrap();
    }
    drop(store);
    let parked = root.0.join("parked-cas");
    fs::rename(&cas, &parked).unwrap();
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let receipt = reader.lookup(commit).unwrap().unwrap();
    assert_eq!(receipt.completion.fence.epoch, 1);
    assert_eq!(receipt.completion.status, OutcomeStatus::Succeeded);
    let page = reader.capture_batches(STREAM, 1, 0, 4).unwrap();
    let [batch] = page.batches.as_slice() else {
        panic!("expected exactly the winning batch");
    };
    assert_eq!(page.next_after, None);
    assert_eq!(batch.commit, commit);
    assert_eq!(batch.capture, winning_observation.capture);
    let [landing] = batch.materializations.as_slice() else {
        panic!("expected exactly one landing");
    };
    assert_eq!(response["revision"], 1);
    assert_eq!(response["schema"], batch.capture.schema);
    assert_eq!(response["materializations"], json!([landing.id]));
    let retained_bundle = reader.lookup_bundle(commit).unwrap().unwrap();
    assert_eq!(
        receipt.completion.outcome,
        batch
            .capture
            .batch_outcome_digest(&retained_bundle.outcome_digest())
            .unwrap()
    );
    fs::rename(&parked, &cas).unwrap();
    assert_eq!(
        artifacts
            .read_verified(&landing.artifact, LIMIT, deadline())
            .unwrap(),
        [SHORT_ROWS, LONG_ROWS][winner].as_bytes()
    );
    let mut changed = descriptor(winning_observation);
    changed["poll"]["utf8"] = json!("[{\"substituted\":true}]");
    refused(
        &call(&write("changed-replay.json", &changed)),
        &[REPLAY_MISMATCH],
    );
    refused(&call(&configs[loser]), &[REPLAY_MISMATCH]);
    assert_eq!(accepted(&call(&configs[winner])), response);
    assert_eq!(reader.lookup(commit).unwrap(), Some(receipt));
    assert_eq!(reader.checkpoint(STREAM).unwrap(), expected_head);
    assert_eq!(reader.pending_outcomes(4).unwrap(), [commit]);
    assert_eq!(reader.capture_batches(STREAM, 1, 0, 4).unwrap(), page);

    if let Some(suffix) = suffix {
        assert_eq!(suffix.rows.as_deref(), Some(SUFFIX_ROWS));
        let next = accepted(&call(&write("accept-suffix.json", &descriptor(&suffix))));
        let next_commit = next["commit"].as_str().unwrap();
        assert_ne!(next_commit, commit);
        assert_eq!(
            reader.checkpoint(STREAM).unwrap(),
            Checkpoint {
                revision: 2,
                cursor: Some(cursor(3))
            }
        );
        let final_page = reader.capture_batches(STREAM, 2, 0, 4).unwrap();
        assert_eq!(final_page.batches.len(), 2);
        assert_eq!(&final_page.batches[0], batch);
        let recovered = &final_page.batches[1];
        assert_eq!(recovered.commit, next_commit);
        assert_eq!(recovered.capture, suffix.capture);
        let [landing] = recovered.materializations.as_slice() else {
            panic!("expected exactly one recovered suffix landing");
        };
        assert_eq!(
            artifacts
                .read_verified(&landing.artifact, LIMIT, deadline())
                .unwrap(),
            SUFFIX_ROWS.as_bytes()
        );
    }
    eprintln!(
        "Verified installed checkpoint contender {winner}, one original receipt/landing, and native stale completion"
    );
}

fn prepare_native(
    store: &mut SqliteTaskStore,
    artifacts: &LocalArtifacts,
    observation: &Completed,
) -> (Completion, ResultBundle) {
    let bytes = observation.rows.as_ref().unwrap().as_bytes();
    let artifact = artifacts
        .install(bytes, LIMIT, Instant::now() + Duration::from_secs(5))
        .unwrap();
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(b"race-native-landing")),
        binding: format!("asset_binding:{}", blob_digest(b"race-native-reader")),
        asset: "race-native-landing".into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(artifact),
            }],
        },
    )
    .unwrap();
    let outcome = observation
        .capture
        .batch_outcome_digest(&bundle.outcome_digest())
        .unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: "race-native".into(),
            task: "poll".into(),
            revision: "original".into(),
        },
        definition: blob_digest(b"race-native-reader"),
        inputs: outcome.clone(),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store
        .submit_capture_batch(
            &invocation,
            &contract,
            STREAM,
            observation.capture.expected_revision,
        )
        .unwrap();
    let worker = store.register_worker("race-native-reader").unwrap();
    let admitted = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(admitted.invocation, invocation);
    (
        Completion {
            commit: "race-native-loser".into(),
            fence: admitted.fence,
            status: OutcomeStatus::Succeeded,
            outcome,
        },
        bundle,
    )
}

fn accepted(output: &Output) -> Value {
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let response: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(response["status"], "accepted");
    response
}

fn refused(output: &Output, expected: &[&str]) {
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let stderr = std::str::from_utf8(&output.stderr).unwrap();
    assert!(expected.contains(&stderr), "{stderr:?}");
}
