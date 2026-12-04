use super::*;
use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    path::Path,
    process::{self, Child, Command, Stdio},
};

const CHILD_ROOT: &str = "RUSTFLOW_TEST_P03_CHILD_ROOT";
const TEST: &str = concat!(
    "native_task::ordinary_object::tests::process_loss::",
    "native_managed_completion_survives_process_loss_at_wal_commit"
);
const LOST: i32 = 73;
const TIMEOUT: Duration = Duration::from_secs(20);
const OUTPUT: &[u8] = br#"{"answer":false}"#;
const EFFECT: &[u8] = b"body ran\n";

fn objects() -> ObjectPlan {
    ObjectPlan {
        outputs: BTreeMap::from([(
            "producer".into(),
            ObjectCodec {
                id: CodecId::Json,
                version: 1,
                max_bytes: 64,
                module: None,
            },
        )]),
    }
}

fn run_child(root: &Path) -> ! {
    let mut writer = SqliteTaskStore::open(&root.join("run.db")).unwrap();
    let worker = writer.register_worker("ordinary-runner").unwrap();
    let admission = writer
        .claim(&task("producer", &objects()).id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    // The fixture body executes in this runner only, after confirmed claim.
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join("body.effect"))
        .unwrap()
        .write_all(EFFECT)
        .unwrap();
    let cas = LocalArtifacts::open(root, local_preview::NAMESPACE).unwrap();
    let output = cas.install(OUTPUT, 64, Instant::now() + TIMEOUT).unwrap();
    let (mut completion, bundle) = success(&admission.fence, ReturnValue::Artifact(output));
    completion.commit = format!("local:{}", admission.fence.attempt);
    // Capture the *proposal* for the oracle, never an acceptance response.
    fs::write(
        root.join("proposal.json"),
        serde_json::to_vec(&completion).unwrap(),
    )
    .unwrap();

    let at_commit = root.join("at-commit");
    writer
        .conn
        .commit_hook(Some(move || {
            // SQLite has staged the writes but is not yet committed. The
            // parent controls the only release; disconnect vetoes COMMIT.
            fs::File::create(&at_commit).is_err() || std::io::stdin().read_exact(&mut [0]).is_err()
        }))
        .unwrap();
    writer.conn.wal_hook(Some(|_, pages| {
        assert!(pages > 0);
        // At this point the transaction is committed, but COMMIT has not
        // returned. Skip all normal close/response/destructor paths.
        process::exit(LOST);
    }));
    writer
        .complete_local_bundle(&completion, &bundle, &cas, 64, Instant::now() + TIMEOUT)
        .unwrap();
    panic!("native acceptance returned before the WAL fault");
}

struct Runner(Child);

impl Drop for Runner {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for_commit(runner: &mut Child, root: &Path) {
    let deadline = Instant::now() + TIMEOUT;
    while !root.join("at-commit").exists() {
        assert_eq!(
            runner.try_wait().unwrap(),
            None,
            "runner failed before COMMIT"
        );
        assert!(Instant::now() < deadline, "runner never reached COMMIT");
        thread::sleep(Duration::from_millis(10));
    }
}

fn inspect(root: &Path) -> Option<serde_json::Value> {
    // Optional consumer check for a matching source-built CLI. The native
    // process/transaction oracles always run even without a CLI build.
    let cli = std::env::var_os("RUSTFLOW_TEST_P03_FLOW_LOCAL")?;
    let pages = || ["run.db", "run.db-wal"].map(|name| fs::read(root.join(name)).unwrap());
    let before = pages();
    let result = Command::new(cli)
        .current_dir(root)
        .args(["inspect", "--db", "run.db"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    assert_eq!(before, pages(), "passive inspection rewrote SQLite history");
    Some(
        serde_json::from_slice::<serde_json::Value>(&result.stdout).unwrap()["tasks"]["producer"]
            .clone(),
    )
}

fn single_attempt(reader: &SqliteTaskStore, fence: &Fence, state: &str) {
    let (id, epoch, worker, actual): (String, i64, String, String) = reader
        .conn
        .query_one("SELECT id,epoch,worker,state FROM attempt", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .unwrap();
    assert_eq!(
        (&id, epoch, &worker),
        (&fence.attempt, fence.epoch, &fence.worker_incarnation)
    );
    assert_eq!(actual, state);
}

#[test]
fn native_managed_completion_survives_process_loss_at_wal_commit() {
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        run_child(Path::new(&root));
    }
    let scratch = Scratch::new("ordinary-object-wal-restart");
    let root = scratch.path();
    let db = root.join("run.db");
    let objects = objects();
    let producer = task("producer", &objects);
    let mut setup = SqliteTaskStore::initialize(&db, local_preview::NAMESPACE).unwrap();
    setup
        .submit_local_object_plan(&[submission(&producer, &[])], &objects)
        .unwrap();
    let cas = LocalArtifacts::initialize(root, local_preview::NAMESPACE).unwrap();
    drop(setup);
    let mut runner = Runner(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--nocapture"])
            .env(CHILD_ROOT, root)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    wait_for_commit(&mut runner.0, root);
    let completion: Completion =
        serde_json::from_slice(&fs::read(root.join("proposal.json")).unwrap()).unwrap();
    let artifact = ArtifactRef::local(
        local_preview::NAMESPACE,
        &blob_digest(OUTPUT),
        OUTPUT.len().try_into().unwrap(),
    )
    .unwrap();
    let (_, expected_bundle) = success(&completion.fence, ReturnValue::Artifact(artifact.clone()));
    assert_eq!(completion.fence.invocation, producer.id);
    assert_eq!(completion.fence.epoch, 1);
    assert_eq!(
        completion.commit,
        format!("local:{}", completion.fence.attempt)
    );
    assert_eq!(completion.outcome, expected_bundle.outcome_digest());
    assert_eq!(completion.status, OutcomeStatus::Succeeded);

    // A fresh read during the actual COMMIT gate cannot distinguish an
    // eventually successful transaction from a rollback. Do not replay.
    let before = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(before.lookup(&completion.commit).unwrap(), None);
    assert_eq!(before.lookup_bundle(&completion.commit).unwrap(), None);
    assert!(before.pending_outcomes(1).unwrap().is_empty());
    assert!(before.ready(None, 1).unwrap().ready.is_empty());
    single_attempt(&before, &completion.fence, "dispatch");
    if let Some(view) = inspect(root) {
        assert_eq!(view, serde_json::json!({"status": "pending"}));
    }
    assert_eq!(fs::read(root.join("body.effect")).unwrap(), EFFECT);
    drop(before);
    runner.0.stdin.take().unwrap().write_all(&[1]).unwrap();
    assert_eq!(runner.0.wait().unwrap().code(), Some(LOST));

    // No writer or runner remains. Reopen and resolve only the original key.
    let after = SqliteTaskStore::open_read_only(&db).unwrap();
    let accepted = Receipt { completion };
    let key = &accepted.completion.commit;
    assert_eq!(after.lookup(key).unwrap().as_ref(), Some(&accepted));
    let bundle = after.lookup_bundle(key).unwrap().unwrap();
    assert_eq!(bundle.canonical_bytes(), expected_bundle.canonical_bytes());
    assert_eq!(
        cas.read_verified(&artifact, 64, Instant::now() + TIMEOUT)
            .unwrap(),
        OUTPUT
    );
    assert_eq!(
        after.pending_outcomes(2).unwrap(),
        std::slice::from_ref(key)
    );
    assert!(after.ready(None, 1).unwrap().ready.is_empty());
    single_attempt(&after, &accepted.completion.fence, "accepted");
    if let Some(view) = inspect(root) {
        assert_eq!(view["status"], "succeeded");
        assert_eq!(view["object"]["artifact"], artifact.to_value());
        assert_eq!(
            view["object"]["codec"],
            serde_json::to_value(&objects.outputs["producer"]).unwrap()
        );
    }

    // Explicit native replay of the original command is not redispatch.
    let mut replay = SqliteTaskStore::open(&db).unwrap();
    assert_eq!(
        replay
            .complete_local_bundle(
                &accepted.completion,
                &expected_bundle,
                &cas,
                0,
                Instant::now()
            )
            .unwrap(),
        accepted
    );
    assert_eq!(
        after.pending_outcomes(2).unwrap(),
        std::slice::from_ref(key)
    );
    single_attempt(&after, &accepted.completion.fence, "accepted");
    assert_eq!(fs::read(root.join("body.effect")).unwrap(), EFFECT);
}
