use super::{super::*, *};
use flow_model::{native_task::Recovery, preview_submission::PreviewSubmission};
use flow_store::native_task::local_preview::NAMESPACE;
use std::{
    collections::BTreeMap,
    env, fs,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    process::Command,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const SOURCE: &str = include_str!("ordinary_deferral_worker.py");
const PYTHON: &str = "RF_DEFERRAL_FIXTURE_PYTHON";

struct Scratch(PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        let root = env::temp_dir().join(format!(
            "flow-deferral-worker-{label}-{}",
            std::process::id()
        ));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        Self(root)
    }

    fn db(&self) -> PathBuf {
        self.0.join("native.sqlite")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }
}

fn setup(path: &Path, source: &str, cutoff: Option<i64>) {
    let producer = invocation(source, "source");
    let child = invocation(source, "dependent");
    let mut store = SqliteTaskStore::initialize(path, NAMESPACE).unwrap();
    store
        .submit_local_preview_plan_with_deadlines(
            &[
                PreviewSubmission {
                    invocation: &producer,
                    predecessors: &[],
                    retry: None,
                },
                PreviewSubmission {
                    invocation: &child,
                    predecessors: &["source".into()],
                    retry: None,
                },
            ],
            None,
            &[],
            &BTreeMap::from_iter(cutoff.map(|cutoff| ("source".to_owned(), cutoff))),
        )
        .unwrap();
}

fn clock_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn wait_past(at: i64) {
    let stop = Instant::now() + Duration::from_secs(8);
    while clock_ms() <= at + 5 {
        assert!(Instant::now() < stop);
        thread::sleep(Duration::from_millis(5));
    }
}

fn python() -> PathBuf {
    let python = PathBuf::from(env::var_os(PYTHON).expect("provide a private fixture interpreter"));
    assert!(python.is_absolute() && python.is_file());
    python
}

fn controller(path: &Path, phase: &str, cutoff: i64) {
    let test = module_path!().split_once("::").unwrap().1;
    let output = Command::new(env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            &format!("{test}::controller_process"),
        ])
        .env("RF_DEFERRAL_PHASE", phase)
        .env("RF_DEFERRAL_DB", path)
        .env("RF_DEFERRAL_CUTOFF", cutoff.to_string())
        .env(PYTHON, python())
        .output()
        .unwrap();
    assert!(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "{phase}: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
#[ignore = "subprocess entry point for supervised_checkpoint_survives_restart"]
fn controller_process() {
    let phase = env::var("RF_DEFERRAL_PHASE").unwrap();
    let path = PathBuf::from(env::var_os("RF_DEFERRAL_DB").unwrap());
    let cutoff: i64 = env::var("RF_DEFERRAL_CUTOFF").unwrap().parse().unwrap();
    let mut store = SqliteTaskStore::open(&path).unwrap();
    let worker = store.register_worker(&phase).unwrap();
    let adapter = Adapter {
        python: &python(),
        source: SOURCE,
        worker: &worker,
    };
    match phase.as_str() {
        "produce" => {
            // A private claim before a checkpoint is retained cannot start a body.
            assert!(adapter.resume(&mut store).unwrap().is_none());
            let (claim, ack) = adapter.start(&mut store, LEASE_MS).unwrap().unwrap();
            assert_eq!(claim.lease_until_ms, cutoff);
            assert_eq!(ack.writer, claim.fence);
        }
        "consume" => {
            let claim = adapter.resume(&mut store).unwrap().unwrap();
            assert_eq!(claim.lease_until_ms, cutoff);
            assert_eq!(claim.fence.epoch, 2);
            assert!(adapter.resume(&mut store).unwrap().is_none());
        }
        _ => panic!("unknown fixture phase"),
    }
}

#[test]
#[ignore = "requires an isolated source SDK on RF_DEFERRAL_FIXTURE_PYTHON"]
fn supervised_checkpoint_survives_restart() {
    let scratch = Scratch::new("restart");
    let cutoff = clock_ms() + 15_000;
    setup(&scratch.db(), SOURCE, Some(cutoff));
    controller(&scratch.db(), "produce", cutoff);

    let source = invocation(SOURCE, "source").id;
    let dependent = invocation(SOURCE, "dependent").id;
    let mut inspect = SqliteTaskStore::open(&scratch.db()).unwrap();
    let ack = inspect.lookup_ordinary_deferral(&source).unwrap().unwrap();
    assert!(ack.eligible_at_ms < cutoff);
    assert_eq!(
        inspect
            .next_deferred_ordinary_preview_wake(&source)
            .unwrap(),
        Some(ack.eligible_at_ms)
    );
    assert!(inspect.pending_outcomes(16).unwrap().is_empty());
    assert!(
        inspect
            .lookup(&format!("local:{}", ack.writer.attempt))
            .unwrap()
            .is_none()
    );
    let worker = inspect.register_worker("inspect").unwrap();
    assert!(
        inspect
            .claim(&dependent, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    wait_past(ack.eligible_at_ms);
    assert!(inspect.claim(&source, &worker, LEASE_MS).unwrap().is_none());
    drop(inspect);

    // New controller process opens the same WAL and launches a new ordinary
    // Python worker. No checkpoint is supplied in argv/env or by the test.
    controller(&scratch.db(), "consume", cutoff);

    let mut store = SqliteTaskStore::open(&scratch.db()).unwrap();
    assert_eq!(store.lookup_ordinary_deferral(&source).unwrap(), Some(ack));
    let started = Instant::now();
    let claim = store.claim(&dependent, &worker, LEASE_MS).unwrap().unwrap();
    assert_eq!(claim.fence.epoch, 1);
    let [predecessor] = claim.predecessors.as_slice() else {
        panic!("expected one success")
    };
    let receipt = store.lookup(&predecessor.commit).unwrap().unwrap();
    assert_eq!(receipt.completion.fence.invocation, source);
    assert_eq!(receipt.completion.fence.epoch, 2);
    assert_eq!(receipt.completion.outcome, predecessor.outcome);
    let value =
        Scalar::from_bundle(&store.lookup_bundle(&predecessor.commit).unwrap().unwrap()).unwrap();
    assert_eq!(value, Scalar::Integer(14));
    let reply = run(
        &python(),
        &Request {
            version: 1,
            source: SOURCE,
            task: "dependent",
            inputs: BTreeMap::from([("value", WireValue::Scalar(value))]),
            object_io: None,
            artifacts: false,
            materialization_assets: &[],
            materialization_slots: None,
            requested_asset: None,
            requested_assets: None,
            recorded_assets: None,
            completed_empty: false,
            empty_asset: None,
        },
        started,
        claim.lease_until_ms,
    )
    .unwrap();
    let AttemptReply::Succeeded(WireValue::Scalar(value)) = reply else {
        panic!("expected ordinary scalar result");
    };
    assert_eq!(value, Scalar::Integer(15));
    finish(
        &mut store,
        &claim,
        Some(value.into_return()),
        None,
        None,
        None,
        Publication::Legacy(started),
    )
    .unwrap();
}

#[test]
#[ignore = "requires an isolated source SDK on RF_DEFERRAL_FIXTURE_PYTHON"]
fn worker_loss_or_invalid_evidence_holds_without_replay() {
    for kind in ["gone", "malformed", "unclean", "late"] {
        let scratch = Scratch::new(kind);
        let marker = scratch.0.join("reply-written");
        let source = match kind {
            "gone" => "import os\nfrom flow_sdk.local import task\n@task\ndef source():\n    os._exit(3)\n".into(),
            "malformed" => "from flow_sdk.local import task\n@task\ndef source():\n    return _fixture_defer(1, b'{\"cursor\":7,\"cursor\":8}')\n".into(),
            // Trusted fault injector: write the normal fixture reply, close the
            // real protocol FD to produce EOF, then exit nonzero or overrun.
            _ => format!(
                r#"import os
import time
from flow_sdk.local import task
@task
def source():
    exit_now, write = os._exit, os.write
    reply_fds = []
    def capture(fd, data):
        reply_fds.append(fd)
        return write(fd, data)
    def terminal(status):
        assert status == 0 and len(reply_fds) == 1
        os.close(reply_fds[0])
        with open({}, "wb") as marker:
            marker.write(b"EOF before exit")
        {}
        exit_now(3)
    os.write = capture
    os._exit = terminal
    return _fixture_defer(1, b'{{"cursor":7}}')
"#,
                json!(marker.to_str().unwrap()),
                if kind == "late" { "time.sleep(30)" } else { "pass" }
            ),
        };
        let lease_ms = 2_000;
        setup(&scratch.db(), &source, None);
        let mut store = SqliteTaskStore::open(&scratch.db()).unwrap();
        let worker = store.register_worker(kind).unwrap();
        let adapter = Adapter {
            python: &python(),
            source: &source,
            worker: &worker,
        };
        let before = clock_ms();
        let error = adapter.start(&mut store, lease_ms).unwrap_err();
        assert!(
            matches!(error, Error::Native) && kind == "malformed"
                || matches!(error, Error::Child) && kind != "malformed",
            "{kind}: {error:?}"
        );
        if matches!(kind, "unclean" | "late") {
            assert_eq!(fs::read(marker).unwrap(), b"EOF before exit");
        }
        drop(store);
        let mut store = SqliteTaskStore::open(&scratch.db()).unwrap();
        let id = invocation(&source, "source").id;
        assert!(store.lookup_ordinary_deferral(&id).unwrap().is_none());
        assert!(store.pending_outcomes(16).unwrap().is_empty());
        let no_launch = Adapter {
            python: &scratch.0.join("no-interpreter"),
            ..adapter
        };
        assert!(no_launch.resume(&mut store).unwrap().is_none());
        if kind != "late" {
            assert_eq!(store.recover_expired(&id).unwrap(), Recovery::NotExpired);
        }
        let stop = Instant::now() + Duration::from_secs(5);
        loop {
            match store.recover_expired(&id).unwrap() {
                Recovery::Held => break,
                Recovery::NotExpired if Instant::now() < stop => thread::sleep(TICK),
                other => panic!("{kind} at {before}: {other:?}"),
            }
        }
        assert!(no_launch.resume(&mut store).unwrap().is_none());
        assert!(no_launch.start(&mut store, LEASE_MS).unwrap().is_none());
        assert!(
            store
                .claim(&invocation(&source, "dependent").id, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn rejects_malformed_envelopes_without_extending_ordinary_reply() {
    let good = br#"{"version":1,"status":"deferred","delay_ms":1,"checkpoint_hex":"7b7d"}"#;
    assert_eq!(deferred_reply(good).unwrap(), (1, b"{}".to_vec()));
    assert!(parse_reply(good).is_err());
    for bad in [
        r#"{"version":1,"status":"deferred","delay_ms":1,"checkpoint_hex":"7b7d","attempt":"self"}"#,
        r#"{"version":1,"status":"deferred","delay_ms":1,"checkpoint_hex":"7b7d","checkpoint_hex":"7b7d"}"#,
        r#"{"version":1,"status":"deferred","delay_ms":1,"checkpoint_hex":"7B7D"}"#,
        r#"[1,"deferred",1,"7b7d"]"#,
    ] {
        assert!(deferred_reply(bad.as_bytes()).is_err());
    }
}
