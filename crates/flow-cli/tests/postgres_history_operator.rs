#![cfg(target_os = "linux")]

use flow_model::{native_history::ObjectPin, native_task::Deployment};
use flow_store::native_history::{HistoryArchive, HistoryOutbox};
use flow_store_postgres::PostgresTasks;
use postgres::{Config, NoTls};
use rustix::process::{Pid, Signal, kill_process_group};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::{
        fs::{MetadataExt, PermissionsExt},
        net::UnixListener,
        process::CommandExt,
    },
    path::PathBuf,
    process::Command,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

#[path = "../../flow-store-postgres/tests/support/renewal_ack.rs"]
mod fixture;
#[path = "../../flow-store-postgres/tests/support/hold_commit.rs"]
#[allow(dead_code)]
mod relay;

const DB: &str = "catalog_static_history";

#[test]
#[ignore = "requires a quarantined stock history dump and its original ACK/archive"]
fn quarantined_history_dump_retains_exact_ack_and_typed_rows() {
    let path = |name| PathBuf::from(std::env::var_os(name).unwrap());
    let expected: Value =
        serde_json::from_slice(&fs::read(path("PG_HISTORY_ORIGINAL_REPORT")).unwrap()).unwrap();
    let expected_pin: ObjectPin = serde_json::from_value(expected["manifest"].clone()).unwrap();
    let origin = Deployment {
        namespace: expected["namespace"].as_str().unwrap().into(),
        incarnation: expected["reserved_incarnation"].as_str().unwrap().into(),
    };
    let mut config = std::env::var("PG_HISTORY_QUARANTINED_DSN")
        .unwrap()
        .parse::<Config>()
        .unwrap();
    config
        .options("-c default_transaction_read_only=on")
        .connect_timeout(Duration::from_secs(3));
    let mut client = config.connect(NoTls).unwrap();
    let state = client
        .query_one(
            "SELECT current_setting('transaction_read_only') = 'on', active,
                    inet_client_addr() IS NULL AND inet_server_addr() IS NULL
                        AND current_setting('listen_addresses') = ''
             FROM flow_native_v1.deployment WHERE singleton",
            &[],
        )
        .unwrap();
    assert!(state.get::<_, bool>(0) && state.get::<_, bool>(2));
    assert!(
        state.get::<_, bool>(1),
        "the raw dump retains its source flag; it must not be represented as a staged restore"
    );
    let copied = PostgresTasks::attach(client, origin.clone()).unwrap();
    let batch = copied
        .history_batch(expected["batch_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(batch.source, origin);
    assert_eq!(batch.manifest.as_ref(), Some(&expected_pin));
    let (manifest, rows) = HistoryArchive::open(&path("PG_HISTORY_ORIGINAL_ARCHIVE"))
        .unwrap()
        .read_pinned_batch(&expected_pin)
        .unwrap();
    assert!(manifest.matches(&batch));
    assert_eq!(rows, batch.events);
    assert_eq!(json!(rows), expected["events"]);
    assert_eq!(json!(manifest.parquet), expected["parquet"]);
}

#[test]
#[ignore = "requires tests/installed/postgres_history.sh"]
fn installed_history_restarts_the_original_bound_batch() {
    let cli = PathBuf::from(std::env::var_os("CATALOG_PG_FLOW").unwrap());
    let socket = PathBuf::from(std::env::var_os("CATALOG_PG_SOCKET").unwrap());
    let work = socket.parent().unwrap();
    let connect = || {
        Config::new()
            .host_path(&socket)
            .user("postgres")
            .dbname(DB)
            .connect_timeout(Duration::from_secs(3))
            .connect(NoTls)
            .unwrap()
    };
    let source = work.join("history-dag.py");
    // Old-route-only fixture: the PostgreSQL history operator, its archive
    // and the archive-backed catalog read the PreviewStore route's outbox. Every
    // plan now runs on the execution engine (whose outbox `rflow
    // history export-engine` exports), so the fixture uses the old command
    // form that only the PreviewStore route admits: a first run pinned to a
    // `provision-postgres` deployment (`--expect-incarnation`), which needs
    // the artifact root and a managed JSON object (`output_codec`) on one
    // task. These readers still read the native task store.
    fs::write(
        &source,
        "from rflow.local import task\n\
         @task(output_codec='json')\n\
         def first():\n    return False\n\
         @task\n\
         def second():\n    return None\n\
         @task(after=['first', 'second'])\n\
         def third():\n    return 42\n",
    )
    .unwrap();
    let command = || {
        let mut command = Command::new(&cli);
        command.env_clear().current_dir(work);
        command
    };
    let dsn = format!("host='{}' dbname={DB} user=postgres", socket.display());
    let cas = work.join("history-cas");
    fs::create_dir(&cas).unwrap();
    fs::set_permissions(&cas, fs::Permissions::from_mode(0o700)).unwrap();
    let provisioned = command()
        .env("RUSTFLOW_POSTGRES_DSN", &dsn)
        .args(["provision-postgres", "--artifact-root"])
        .arg(&cas)
        .output()
        .unwrap();
    assert!(
        provisioned.status.success() && provisioned.stderr.is_empty(),
        "{provisioned:?}"
    );
    let provisioned: Value = serde_json::from_slice(&provisioned.stdout).unwrap();
    let seeded = command()
        .env("RUSTFLOW_POSTGRES_DSN", &dsn)
        .args(["run", "--postgres", "--artifact-root"])
        .arg(&cas)
        .arg("--expect-incarnation")
        .arg(provisioned["incarnation"].as_str().unwrap())
        .arg(&source)
        .output()
        .unwrap();
    assert!(
        seeded.status.success() && seeded.stderr.is_empty(),
        "{seeded:?}"
    );
    fs::remove_file(source).unwrap();
    let mut admin = connect();
    let row = admin
        .query_one(
            "SELECT namespace, incarnation FROM flow_native_v1.deployment",
            &[],
        )
        .unwrap();
    let deployment = Deployment {
        namespace: row.get(0),
        incarnation: row.get(1),
    };
    let mut native = PostgresTasks::attach(connect(), deployment.clone()).unwrap();
    // These exact commit IDs are known before any history reservation.
    let commits = native.pending_outcomes(3).unwrap();
    let [member, another_member, unrelated] = commits.as_slice() else {
        panic!("expected three native outcomes, got {commits:?}");
    };
    // Delivery acknowledgement is independent of archive membership and ACK.
    assert!(native.acknowledge_outcome(member).unwrap());
    let archive = work.join("history-archive");
    let away = work.join("history-away");
    let detached = work.join("history-detached");
    for path in [&archive, &detached] {
        fs::create_dir(path).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let profile = work.join("pg-history.json");
    let mut configured = json!({
        "version":1, "namespace":deployment.namespace, "incarnation":deployment.incarnation,
        "socket_dir":socket, "socket_owner_uid":fs::metadata(&socket).unwrap().uid(),
        "port":5432, "database":DB, "owner_role":"postgres", "archive":archive,
    });
    let write_profile = |value: &Value| {
        fs::write(&profile, value.to_string()).unwrap();
        fs::set_permissions(&profile, fs::Permissions::from_mode(0o600)).unwrap();
    };
    write_profile(&configured);
    let history = |operation: &str| {
        let mut command = command();
        command
            .env(
                "RUSTFLOW_POSTGRES_DSN",
                "postgres://ambient.invalid/ignored",
            )
            .args(["history", operation])
            .arg(&profile);
        command
    };
    let export = |limit: &str| {
        let mut command = history("export-next-postgres");
        command.args(["--limit", limit]);
        command
    };
    let read_ack = |id: &str| {
        let mut command = history("read-ack-postgres");
        command.arg(id);
        command
    };
    let read_member = |commit: &str| {
        let mut command = history("read-ack-postgres");
        command.args(["--commit", commit]);
        command
    };
    let checked = |output: std::process::Output| {
        assert!(
            output.status.success() && output.stderr.is_empty(),
            "{output:?}"
        );
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    let refused = |output: std::process::Output| {
        assert!(
            !output.status.success() && output.stdout.is_empty(),
            "{output:?}"
        );
    };
    refused(export("2").output().unwrap());
    assert_eq!(fs::read_dir(&archive).unwrap().count(), 0);
    assert_eq!(
        checked(history("enroll-postgres").output().unwrap()),
        json!({"status":"enrolled"})
    );
    assert!(native.reserve_history(2).is_err());
    let refused_ack = |output: std::process::Output| {
        assert_eq!(output.stderr, b"rflow: HISTORY_ACK_UNCONFIRMED\n");
        refused(output);
    };
    refused_ack(read_member(member).output().unwrap());
    let recovery = command()
        .env(
            "RUSTFLOW_POSTGRES_DSN",
            format!("host='{}' dbname={DB} user=postgres", socket.display()),
        )
        .args(["recovery-deactivate", "--postgres", "--expect-incarnation"])
        .arg(&deployment.incarnation)
        .output()
        .unwrap();
    refused(recovery);
    assert!(PostgresTasks::stage_restore(&mut connect(), &deployment).is_err());
    let active: bool = admin
        .query_one("SELECT active FROM flow_native_v1.deployment", &[])
        .unwrap()
        .get(0);
    assert!(active);

    // The archive is already durable when the exporter reaches this test-only
    // trigger. Block the ACK, then kill the actual installed publisher.
    admin
        .batch_execute(
            "CREATE FUNCTION public.fixture_before_history_ack() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(9182); RETURN NEW; END $$;
         CREATE TRIGGER fixture_before_history_ack BEFORE UPDATE ON flow_native_v1.history_batch
         FOR EACH ROW EXECUTE FUNCTION public.fixture_before_history_ack();
         SELECT pg_advisory_lock(9182);",
        )
        .unwrap();
    let mut exporter = export("2").process_group(0).spawn().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let pid =
        loop {
            if let Some(row) = admin.query_opt(
            "SELECT pid FROM pg_stat_activity WHERE application_name = 'rustflow_local_history'
                AND wait_event_type = 'Lock' AND lower(wait_event) = 'advisory'", &[],
        ).unwrap() {
            break row.get::<_, i32>(0);
        }
            assert!(exporter.try_wait().unwrap().is_none() && Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        };
    kill_process_group(Pid::from_child(&exporter), Signal::KILL).unwrap();
    assert!(!exporter.wait().unwrap().success());
    assert!(
        admin
            .query_one("SELECT pg_terminate_backend($1, 3000)", &[&pid])
            .unwrap()
            .get::<_, bool>(0)
    );
    admin
        .batch_execute(
            "SELECT pg_advisory_unlock(9182);
         DROP TRIGGER fixture_before_history_ack ON flow_native_v1.history_batch;
         DROP FUNCTION public.fixture_before_history_ack()",
        )
        .unwrap();
    let id: String = admin
        .query_one(
            "SELECT id FROM flow_native_v1.history_batch WHERE manifest_hash IS NULL",
            &[],
        )
        .unwrap()
        .get(0);
    let reserved = native.history_batch(&id).unwrap().unwrap();
    assert_eq!(
        reserved.member_ids(),
        [member.clone(), another_member.clone()]
    );
    refused_ack(read_ack(&id).output().unwrap());
    refused_ack(read_member(member).output().unwrap());
    let files = HistoryArchive::open(&archive)
        .unwrap()
        .read_batch_references(&reserved)
        .unwrap()
        .unwrap();
    let manifest = archive.join(&files.manifest.path);
    let parquet = archive.join(&files.parquet.path);
    let immutable = || {
        [
            fs::metadata(&manifest).unwrap().ino(),
            fs::metadata(&parquet).unwrap().ino(),
        ]
    };
    let inodes = immutable();

    // Even the same directory inode and exact existing files cannot authorize
    // ACK at an alternate locator. The native raw API refuses another archive.
    fs::rename(&archive, &away).unwrap();
    configured["archive"] = json!(away);
    write_profile(&configured);
    refused(export("1").output().unwrap());
    fs::rename(&away, &archive).unwrap();
    configured["archive"] = json!(archive);
    write_profile(&configured);
    let outside = HistoryArchive::open(&detached).unwrap();
    let duplicate = outside.publish(&reserved).unwrap();
    assert!(
        HistoryArchive::open(&archive)
            .unwrap()
            .publish(&reserved)
            .is_err()
    );
    assert!(native.acknowledge_history(&duplicate).is_err());
    assert_eq!(native.history_batch(&id).unwrap().unwrap(), reserved);

    let original = archive.join("fixture-original-parquet");
    fs::rename(&parquet, &original).unwrap();
    fs::write(&parquet, b"damaged fixture").unwrap();
    refused(export("1").output().unwrap());
    assert_eq!(fs::read(&parquet).unwrap(), b"damaged fixture");
    assert_eq!(native.history_batch(&id).unwrap().unwrap(), reserved);
    fs::rename(&original, &parquet).unwrap();

    // Resume the existing reservation through the test-only wire relay.
    // Attach and reservation each commit once; exact files need no new links,
    // so the third COMMIT is the ACK. Observe it independently before closing
    // both reply streams, while the installed CLI is still waiting.
    let proxy = work.join("p");
    fs::create_dir(&proxy).unwrap();
    fs::set_permissions(&proxy, fs::Permissions::from_mode(0o700)).unwrap();
    let proxy_socket = proxy.join(".s.PGSQL.5432");
    let listener = UnixListener::bind(&proxy_socket).unwrap();
    fs::set_permissions(&proxy_socket, fs::Permissions::from_mode(0o700)).unwrap();
    listener.set_nonblocking(true).unwrap();
    configured["socket_dir"] = json!(proxy);
    write_profile(&configured);
    let upstream = socket.join(".s.PGSQL.5432");
    let snapshot = |admin: &mut postgres::Client| -> (String, String) {
        let row = admin.query_one(
            "SELECT
              (SELECT jsonb_agg(to_jsonb(b) || jsonb_build_object('xmin', xmin::text) ORDER BY id)
                 FROM flow_native_v1.history_batch b)::text,
              (SELECT jsonb_agg(to_jsonb(o) || jsonb_build_object('xmin', xmin::text) ORDER BY commit_id)
                 FROM flow_native_v1.outcome_outbox o)::text",
            &[],
        ).unwrap();
        (row.get(0), row.get(1))
    };
    let before_read = thread::scope(|scope| {
        let (closed, _wait_closed) = mpsc::sync_channel(1);
        let relayer = scope.spawn(|| {
            let mut committed = None;
            relay::at_commit(listener, &upstream, 3, closed, |_, _| {
                let ack = admin.query_one(
                    "SELECT manifest_hash, manifest_size FROM flow_native_v1.history_batch WHERE id = $1",
                    &[&id],
                ).unwrap();
                assert_eq!(ack.get::<_, String>(0), files.manifest.sha256);
                assert_eq!(ack.get::<_, i64>(1), files.manifest.size as i64);
                committed = Some(snapshot(&mut admin));
            });
            committed.unwrap()
        });
        let lost = export("1").output().unwrap();
        assert_eq!(lost.stderr, b"rflow: HISTORY_EXPORT_UNCONFIRMED\n");
        refused(lost);
        relayer.join().unwrap()
    });
    configured["socket_dir"] = json!(socket);
    write_profile(&configured);
    // Recover with only the original commit ID, then retain its verified pin.
    let result = checked(read_member(member).output().unwrap());
    assert_eq!(
        result,
        json!({"status":"acknowledged","batch_id":id,"manifest":files.manifest})
    );
    assert_eq!(checked(read_ack(&id).output().unwrap()), result);
    assert_eq!(
        checked(read_member(another_member).output().unwrap()),
        result
    );
    refused_ack(read_member(unrelated).output().unwrap());
    refused_ack(read_member("unknown-commit").output().unwrap());
    refused(read_member("invalid commit").output().unwrap());
    refused(read_ack(&id).args(["--commit", member]).output().unwrap());
    refused(
        read_member(member)
            .args(["--commit", unrelated])
            .output()
            .unwrap(),
    );
    refused(history("read-ack-postgres").output().unwrap());
    let unknown = format!("sha256:{}", "0".repeat(64));
    refused(read_ack(&unknown).output().unwrap());
    refused(read_ack("latest").output().unwrap());
    configured["incarnation"] = json!("wrong-incarnation");
    write_profile(&configured);
    refused(read_ack(&id).output().unwrap());
    refused(read_member(member).output().unwrap());
    configured["incarnation"] = json!(deployment.incarnation);
    fs::rename(&archive, &away).unwrap();
    configured["archive"] = json!(away);
    write_profile(&configured);
    refused(read_ack(&id).output().unwrap());
    refused(read_member(member).output().unwrap());
    fs::rename(&away, &archive).unwrap();
    configured["archive"] = json!(archive);
    write_profile(&configured);
    let saved = archive.join("fixture-saved-manifest");
    fs::rename(&manifest, &saved).unwrap();
    refused(read_ack(&id).output().unwrap());
    refused_ack(read_member(member).output().unwrap());
    fs::write(&manifest, b"damaged manifest").unwrap();
    refused(read_ack(&id).output().unwrap());
    refused_ack(read_member(member).output().unwrap());
    assert_eq!(fs::read(&manifest).unwrap(), b"damaged manifest");
    fs::rename(saved, &manifest).unwrap();
    fs::rename(&parquet, &original).unwrap();
    fs::write(&parquet, b"damaged parquet").unwrap();
    refused(read_ack(&id).output().unwrap());
    refused_ack(read_member(member).output().unwrap());
    assert_eq!(fs::read(&parquet).unwrap(), b"damaged parquet");
    fs::rename(original, &parquet).unwrap();
    assert_eq!(snapshot(&mut admin), before_read);
    assert_eq!(immutable(), inodes);
    let accepted = native.history_batch(&id).unwrap().unwrap();
    assert_eq!(accepted.events, reserved.events);
    assert_eq!(accepted.manifest, Some(files.manifest.clone()));
    let second = checked(export("1").output().unwrap());
    assert_eq!(second["status"], "acknowledged");
    assert_ne!(second["manifest"], result["manifest"]);
    assert_eq!(checked(read_member(member).output().unwrap()), result);
    let later = checked(read_member(unrelated).output().unwrap());
    assert_eq!(later["manifest"], second["manifest"]);
    assert_ne!(later["batch_id"], result["batch_id"]);
    assert_eq!(
        checked(export("1").output().unwrap()),
        json!({"status":"no_work"})
    );
    // Detached overlay was deliberately published outside the authority above.
    // Replace that fixture with the exact acknowledged archive object copies.
    for pin in [&files.manifest, &files.parquet] {
        fs::copy(archive.join(&pin.path), detached.join(&pin.path)).unwrap();
    }
    let ack = work.join("history-ack.json");
    fs::write(&ack, serde_json::to_vec(&result["manifest"]).unwrap()).unwrap();
    fs::set_permissions(ack, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(
        work.join("history-events.json"),
        serde_json::to_vec(&accepted.events).unwrap(),
    )
    .unwrap();
}
