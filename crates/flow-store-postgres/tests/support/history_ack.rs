use std::{fs, os::unix::net::UnixListener, sync::mpsc, thread};

use flow_model::native_history::{BatchManifest, OutcomeBatch};
use postgres::config::{Host, SslMode};

use super::{
    ArchiveScratch, Client, Config, Deployment, Error, HistoryArchive, HistoryOutbox,
    PostgresTasks, TaskCommands, fixture_profile, fixture_session, submit_and_claim,
};

#[path = "renewal_ack.rs"]
mod fixture;
#[path = "hold_commit.rs"]
#[allow(dead_code)] // Only the immediate disconnect variant is needed here.
mod relay;

fn sole_ack(client: &mut Client) -> (String, String, i64, String) {
    // No filter: a second batch fails query_one. A changed xmin detects
    // a redundant ACK UPDATE even if the replay writes identical values.
    let row = client
        .query_one(
            "SELECT id, manifest_hash, manifest_size, xmin::text FROM flow_native_v1.history_batch",
            &[],
        )
        .unwrap();
    (row.get(0), row.get(1), row.get(2), row.get(3))
}

#[test]
#[ignore = "requires a fresh socket-only PostgreSQL database; see native-task-postgres-outbox.md"]
fn history_ack_replays_after_commit_reply_loss() {
    let profile = fixture_profile("RUSTFLOW_TEST_POSTGRES_HISTORY_ACK");
    let [Host::Unix(socket_dir)] = profile.get_hosts() else {
        panic!("use one private PostgreSQL Unix socket directory");
    };
    let port = profile.get_ports().first().copied().unwrap_or(5432);
    let socket_name = format!(".s.PGSQL.{port}");
    let upstream = socket_dir.join(&socket_name);
    let dep = Deployment {
        namespace: "history-ack-test".into(),
        incarnation: "history-ack-fixture-v1".into(),
    };
    let mut admin = fixture_session(profile.clone());
    PostgresTasks::initialize(&mut admin, &dep).unwrap();
    let mut writer = PostgresTasks::attach(fixture_session(profile.clone()), dep.clone()).unwrap();
    let worker = writer.register_worker("fixture").unwrap();
    let first = submit_and_claim(&mut writer, &worker, "first", "commit-a");
    let second = submit_and_claim(&mut writer, &worker, "second", "commit-b");
    writer.complete(&first).unwrap();
    writer.complete(&second).unwrap();
    let pending = writer.reserve_history(2).unwrap().unwrap();
    assert_eq!(pending.member_ids(), [first.commit, second.commit]);
    assert!(pending.manifest.is_none());
    let scratch = ArchiveScratch::new();
    let archive = HistoryArchive::open(&scratch.0).unwrap();
    let published = archive.publish(&pending).unwrap();
    let original = published.batch();
    let refs = archive.read_batch_references(&pending).unwrap().unwrap();
    assert_eq!(
        writer.history_batch(&pending.batch_id).unwrap(),
        Some(pending.clone()),
        "Parquet and manifest publication must precede SQL ACK"
    );
    drop(archive);
    drop(writer);

    let proxy = ArchiveScratch::new();
    let listener = UnixListener::bind(proxy.0.join(socket_name)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut proxied = Config::new();
    proxied
        .host_path(&proxy.0)
        .port(port)
        .user(profile.get_user().expect("explicit fixture user"))
        .dbname(profile.get_dbname().expect("explicit fixture database"))
        .ssl_mode(SslMode::Disable);
    if let Some(password) = profile.get_password() {
        proxied.password(password);
    }
    let committed = thread::scope(|scope| {
        let (closed, _wait_closed) = mpsc::sync_channel(1);
        let relayer = scope.spawn(|| {
            let mut committed = None;
            // COMMIT 1 is attach's read-only snapshot; COMMIT 2 is the
            // production history ACK. Inspect before dropping both replies.
            relay::at_commit(listener, &upstream, 2, closed, |_, _| {
                let ack = sole_ack(&mut admin);
                assert_eq!(ack.0, original.batch_id);
                assert_eq!(ack.1, refs.manifest.sha256);
                assert_eq!(ack.2, i64::try_from(refs.manifest.size).unwrap());
                committed = Some(ack);
            });
            committed.unwrap()
        });
        let mut sink = PostgresTasks::attach(fixture_session(proxied), dep.clone()).unwrap();
        assert!(matches!(
            sink.acknowledge_history(&published),
            Err(Error::Database(err)) if err.is_closed()
        ));
        relayer.join().unwrap()
    });

    let mut reopened = PostgresTasks::attach(fixture_session(profile), dep).unwrap();
    let retained = reopened.history_batch(&pending.batch_id).unwrap().unwrap();
    assert_eq!(&retained, original);
    let archive = HistoryArchive::open(&scratch.0).unwrap();
    let bytes = archive.read_acknowledged_manifest(&retained).unwrap();
    assert_eq!(
        archive.read_batch_references(&retained).unwrap(),
        Some(refs)
    );
    let replay = archive.publish(&retained).unwrap();
    assert_eq!(replay.batch(), original);
    reopened.acknowledge_history(&replay).unwrap();

    // Obtain genuine exporter proofs, not fabricated DurableBatch values.
    // A separate scratch archive is used only to construct refusal inputs.
    let other_dir = ArchiveScratch::new();
    let other = HistoryArchive::open(&other_dir.0).unwrap();
    let mut changed = pending.clone();
    changed.events.pop().unwrap();
    changed.batch_id = OutcomeBatch::identity(&changed.source, &changed.events).unwrap();
    assert_ne!(changed.batch_id, pending.batch_id);
    let changed_batch = other.publish(&changed).unwrap();
    assert!(matches!(
        reopened.acknowledge_history(&changed_batch),
        Err(Error::Invariant)
    ));
    assert!(reopened.history_batch(&changed.batch_id).unwrap().is_none());

    // Same batch, typed rows and Parquet pin, but a different valid manifest
    // encoding. Publication can verify it; SQL must refuse to re-pin.
    let pin = original.manifest.as_ref().unwrap();
    let manifest = BatchManifest::decode_pinned(pin, &bytes).unwrap();
    fs::copy(
        scratch.0.join(&manifest.parquet.path),
        other_dir.0.join(&manifest.parquet.path),
    )
    .unwrap();
    fs::write(
        other_dir.0.join(&pin.path),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    let changed_manifest = other.publish(&pending).unwrap();
    assert_ne!(changed_manifest.batch().manifest.as_ref(), Some(pin));
    assert!(matches!(
        reopened.acknowledge_history(&changed_manifest),
        Err(Error::Invariant)
    ));
    assert!(archive.export_next(&mut reopened, 1).unwrap().is_none());
    assert_eq!(
        reopened.history_batch(&pending.batch_id).unwrap(),
        Some(retained)
    );
    assert_eq!(sole_ack(&mut admin), committed);
    assert_eq!(fs::read_dir(&scratch.0).unwrap().count(), 2);
}
