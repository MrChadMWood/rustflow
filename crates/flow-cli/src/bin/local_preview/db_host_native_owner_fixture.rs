use super::*;
use crate::runner::{PostgresTasks, RUN, TaskCommands, postgres_test_support::relay};
use std::{
    fs as std_fs,
    io::ErrorKind,
    os::unix::{fs::DirBuilderExt, net::UnixListener},
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::{SystemTime, UNIX_EPOCH},
};

const PLAN: &[u8] = br#"{"version":1,"source":"def produce():\n    return {'count': 41}\n","tasks":[{"name":"produce","inputs":{},"output_codec":{"id":"json","version":1,"max_bytes":64}}],"artifacts":true}"#;

fn mkdir(path: &Path) {
    std_fs::DirBuilder::new().mode(0o700).create(path).unwrap();
}

fn open_directory(path: &Path) -> File {
    directory(fs::open(path, OPEN_READ | OFlags::DIRECTORY, Mode::empty())).unwrap()
}

fn setup(owner: &Owner, native: bool) {
    let manifest = |owner: &Owner| {
        let mut manifest = owner.manifest();
        if !native {
            manifest.as_object_mut().unwrap().remove("launch_owner");
        }
        encode(&manifest).unwrap()
    };
    mkdir(&owner.root);
    open_directory(owner.root.parent().unwrap())
        .sync_all()
        .unwrap();
    let root = open_directory(&owner.root);
    let assignments = owner.root.join(ASSIGNMENTS);
    mkdir(&assignments);
    root.sync_all().unwrap();
    for (dir, name, record) in [
        (&open_directory(&assignments), "plan", manifest(owner)),
        (&root, "plan", manifest(owner)),
        (&root, "policy", encode(&owner.policy()).unwrap()),
        (&root, "run-0", encode(&owner.run()).unwrap()),
    ] {
        write_once(dir, name, &record).unwrap();
    }
}

fn millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .try_into()
        .unwrap()
}

fn owner(
    root: PathBuf,
    socket: PathBuf,
    deployment: Deployment,
    system: u64,
    database: &str,
    oid: u32,
) -> Owner {
    Owner {
        root,
        service_instance: "native-owner-fixture".into(),
        bounds: Bounds {
            slots: 2,
            sql_starts_per_slot: JOINED_STARTS,
            stage_bytes_per_slot: 4096,
            fds_per_slot: 32,
        },
        readiness_socket: socket.clone(),
        approved: Registration {
            server_run: "fixture-run".into(),
            deployment,
            slot: 0,
            system_identifier: system,
            database_oid: oid,
            database: database.into(),
            socket,
            role: "rf_register".into(),
            plan_sha256: blob_digest(PLAN),
            invocation: InvocationId {
                run: RUN.into(),
                revision: Plan::read(PLAN).unwrap().digest().unwrap(),
                task: "produce".into(),
            },
            task_cutoff_ms: millis() + 60_000,
        },
        decoder_sha256: blob_digest(b"independently approved fixture decoder"),
        cutoff_ns: now_ns() + 5_000_000_000,
    }
}

fn debit_path(owner: &Owner) -> PathBuf {
    owner.root.join(ASSIGNMENTS).join("slot-0")
}

fn forbidden(_: Handoff<'_>) {
    panic!("worker endpoints released");
}

fn no_ack(_: AckPhase, _: &RegistrationSelection) -> Result<()> {
    panic!("connector returned a successful ACK");
}

fn readiness(owner: &Owner) -> Downstream<'_> {
    Downstream {
        purpose: WORKER_READINESS,
        service_instance: &owner.service_instance,
        target: &owner.approved,
        socket: &owner.readiness_socket,
        decoder_sha256: &owner.decoder_sha256,
        cutoff_ns: owner.cutoff_ns,
    }
}

fn withhold_readiness_ack<T>(
    listener: &UnixListener,
    upstream: &Path,
    launch: impl FnOnce() -> T,
) -> T {
    let listener = listener.try_clone().unwrap();
    thread::scope(|scope| {
        let (held, wait_held) = mpsc::sync_channel(1);
        let (closed, wait_closed) = mpsc::sync_channel(1);
        let (release, wait_release) = mpsc::sync_channel(1);
        let relay = scope.spawn(|| {
            relay::hold_commit(listener, upstream, 1, held, closed, wait_release);
        });
        let result = launch();
        let observe = Duration::from_secs(1);
        wait_held.recv_timeout(observe).unwrap();
        assert!(wait_closed.recv_timeout(observe).unwrap());
        release.send(()).unwrap();
        relay.join().unwrap();
        result
    })
}

fn closed(peers: &[OwnedFd; 3]) {
    for peer in &peers[..2] {
        let mut byte = [0; 1];
        assert_eq!(
            net::recv(peer, &mut byte[..], net::RecvFlags::DONTWAIT)
                .unwrap()
                .1,
            0
        );
    }
    assert_eq!(
        net::send(&peers[2], b"closed", net::SendFlags::DONTWAIT),
        Err(Errno::CONNREFUSED)
    );
}

#[test]
fn preflight_and_interrupted_debit_fail_closed() {
    let parent = std::env::temp_dir().join(format!("rf-owner-{}-{}", std::process::id(), now_ns()));
    mkdir(&parent);
    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std_fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(parent.clone());
    // The fixture setup fsyncs a private parent; no production initializer.
    let mut owner = owner(
        parent.join("legacy"),
        parent.join(".s.PGSQL.5432"),
        Deployment {
            namespace: NAMESPACE.into(),
            incarnation: "incarnation".into(),
        },
        1234,
        "postgres",
        1,
    );
    setup(&owner, false);
    let launch = |o: &Owner, r: &Registration, bytes: &[u8]| {
        o.launch(
            r,
            readiness(o),
            bytes,
            pairs().unwrap().0,
            no_ack,
            forbidden,
        )
    };
    assert_eq!(launch(&owner, &owner.approved, PLAN), Err(Stop::Refused));
    assert!(!debit_path(&owner).exists());
    owner.root = parent.join("native");
    setup(&owner, true);
    let mut wrong = owner.approved.clone();
    wrong.database_oid += 1;
    assert_eq!(launch(&owner, &wrong, PLAN), Err(Stop::Refused));
    assert_eq!(
        launch(&owner, &owner.approved, b"other bytes"),
        Err(Stop::Refused)
    );
    owner.bounds.sql_starts_per_slot -= 1;
    assert_eq!(launch(&owner, &owner.approved, PLAN), Err(Stop::Refused));
    owner.bounds.sql_starts_per_slot = JOINED_STARTS;
    assert!(!debit_path(&owner).exists());
    // Same flock conflicts even for distinct opens in the same address space.
    let gate = owner.gate().unwrap();
    assert_eq!(launch(&owner, &owner.approved, PLAN), Err(Stop::Busy));
    assert!(!debit_path(&owner).exists());
    let dir = owner.assignment_dir(&gate).unwrap();
    write_once(&dir, "slot-0", b"{").unwrap();
    drop(gate);
    assert_eq!(launch(&owner, &owner.approved, PLAN), Err(Stop::Spent));
    assert_eq!(std_fs::read(debit_path(&owner)).unwrap(), b"{");
    let root = open_directory(&owner.root);
    write_once(&root, "closed-0", &encode(&owner.run()).unwrap()).unwrap();
    assert_eq!(launch(&owner, &owner.approved, PLAN), Err(Stop::Refused));
}

fn admin(socket_dir: &Path, database: &str) -> postgres::Client {
    postgres::Config::new()
        .host_path(socket_dir)
        .dbname(database)
        .user("postgres")
        .ssl_mode(postgres::config::SslMode::Disable)
        .connect_timeout(Duration::from_secs(3))
        .options("-c statement_timeout=3000 -c lock_timeout=2000")
        .connect(postgres::NoTls)
        .unwrap()
}

fn check_cutover(base: &Path, owner: &Owner) {
    assert!(!owner.root.exists());
    let r = &owner.approved;
    let debit = owner.debit(r, "not-a-grant").unwrap();
    let debit: Value = serde_json::from_slice(&debit).unwrap();
    // Independent native reservation and authenticated database pins go into
    // the trusted fixture coordinator, not the other way around. Its successful
    // exit attests that it consumed the exact durable local retirement record.
    let review = json!({
        "root": owner.root,
        "manifest": owner.manifest(),
        "run": owner.run(),
        "registration": debit["registration"],
        "decoder_sha256": owner.decoder_sha256,
    });
    let mut child = Command::new("timeout")
        .args([
            "--kill-after=2s",
            "25s",
            "python3",
            "-E",
            "-B",
            "-m",
            "tools.tests.db_host_owner_cutover",
            "coordinate",
        ])
        .arg(base)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&encode(&review).unwrap())
        .unwrap();
    assert!(child.wait().unwrap().success(), "cutover not confirmed");
    assert!(
        !owner.root.exists(),
        "fixture must never adopt a ready root"
    );
}

#[test]
#[ignore = "use the disposable cached PG16.4 socket harness only"]
fn live_native_launch_custody() {
    let base = PathBuf::from(std::env::var_os("RF_NATIVE_OWNER_FIXTURE").unwrap());
    let wire = base.join("wire");
    let socket = wire.join(".s.PGSQL.5432");
    let log = wire.join("server.log");
    let mut provisioner = admin(&wire, "postgres");
    assert_eq!(
        provisioner
            .query_one("SHOW server_version_num", &[])
            .unwrap()
            .get::<_, String>(0),
        "160004"
    );
    let store = PostgresTasks::initialize_local_preview(admin(&wire, "postgres")).unwrap();
    let deployment = store.deployment().clone();
    drop(store);
    provisioner.batch_execute("
        CREATE ROLE rf_register LOGIN;
        GRANT USAGE ON SCHEMA flow_native_v1 TO rf_register;
        GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO rf_register;
        GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO rf_register;
        GRANT UPDATE (singleton) ON flow_native_v1.deployment, flow_native_v1.placement_head TO rf_register;
        GRANT UPDATE ON flow_native_v1.invocation TO rf_register;
        GRANT INSERT ON flow_native_v1.invocation, flow_native_v1.preview_object_plan, flow_native_v1.worker TO rf_register;
    ").unwrap();
    for database in [
        "rf_registration_lost",
        "rf_wrong_generation",
        "rf_lost",
        "rf_wire_lost",
        "rf_late",
        "rf_closed",
    ] {
        provisioner
            .batch_execute(&format!("CREATE DATABASE {database} TEMPLATE postgres"))
            .unwrap();
    }
    let system = provisioner
        .query_one(
            "SELECT system_identifier::text FROM pg_control_system()",
            &[],
        )
        .unwrap()
        .get::<_, String>(0)
        .parse()
        .unwrap();
    let generation: String = provisioner
        .query_one(
            "SELECT extract(epoch FROM pg_postmaster_start_time())::text",
            &[],
        )
        .unwrap()
        .get(0);
    let instance = std_fs::read_to_string(base.join("cid")).unwrap();
    for (database, failure) in [
        ("postgres", None),
        ("rf_registration_lost", Some(Stop::Unconfirmed)),
        ("rf_wrong_generation", Some(Stop::Unconfirmed)),
        ("rf_lost", Some(Stop::Unconfirmed)),
        ("rf_wire_lost", Some(Stop::Unconfirmed)),
        ("rf_late", Some(Stop::Expired)),
        ("rf_closed", Some(Stop::Refused)),
    ] {
        let oid = provisioner
            .query_one(
                "SELECT oid FROM pg_database WHERE datname = $1",
                &[&database],
            )
            .unwrap()
            .get(0);
        let mut owner = owner(
            base.join(database),
            socket.clone(),
            deployment.clone(),
            system,
            database,
            oid,
        );
        owner.service_instance = instance.trim().into();
        owner.approved.server_run = generation.clone();
        if database == "rf_wrong_generation" {
            // Both local operands agree, but the authenticated peer is not
            // the pinned postmaster generation. Registration alone cannot
            // satisfy this downstream session check.
            owner.approved.server_run = "different-generation".into();
        }
        if database == "postgres" {
            owner.bounds.slots = 1;
        }
        let before = std_fs::metadata(&log).unwrap().len() as usize;
        if database == "postgres" {
            check_cutover(&base, &owner);
        }
        let listener = (database == "rf_wire_lost").then(|| {
            // Registration still dials PostgreSQL directly. Only the separate,
            // independently pinned readiness endpoint withholds the result.
            let dir = base.join("relay");
            mkdir(&dir);
            owner.readiness_socket = dir.join(".s.PGSQL.5432");
            let listener = UnixListener::bind(&owner.readiness_socket).unwrap();
            listener.set_nonblocking(true).unwrap();
            listener
        });
        owner.cutoff_ns = now_ns()
            + if listener.is_some() {
                3_000_000_000
            } else {
                5_000_000_000
            };
        setup(&owner, true);
        let debit = debit_path(&owner);
        let selection = debit.with_file_name("slot-0-selection");
        if database == "postgres" {
            let mut substituted = owner.approved.clone();
            substituted.database_oid += 1;
            for downstream in [
                Downstream {
                    purpose: "issuer-allocation",
                    ..readiness(&owner)
                },
                Downstream {
                    target: &substituted,
                    ..readiness(&owner)
                },
                Downstream {
                    socket: &owner.root.join(".s.PGSQL.5432"),
                    ..readiness(&owner)
                },
                Downstream {
                    cutoff_ns: owner.cutoff_ns + 1,
                    ..readiness(&owner)
                },
            ] {
                let (ends, peers) = pairs().unwrap();
                assert_eq!(
                    owner.launch(&owner.approved, downstream, PLAN, ends, no_ack, forbidden),
                    Err(Stop::Refused)
                );
                closed(&peers);
                assert!(!debit.exists());
                assert!(!selection.exists());
            }
            assert_eq!(std_fs::metadata(&log).unwrap().len() as usize, before);
        }
        let (ends, peers) = pairs().unwrap();
        let mut acks = Vec::new();
        let observe = |phase, ack: &RegistrationSelection| {
            assert_eq!(ack.invocation, owner.approved.invocation);
            assert_eq!(owner.gate().unwrap_err(), Stop::Busy);
            let slot: Value = serde_json::from_slice(&std_fs::read(&debit).unwrap()).unwrap();
            assert_eq!(
                std_fs::read(&debit).unwrap(),
                owner
                    .debit(&owner.approved, slot["commit"].as_str().unwrap())
                    .unwrap()
            );
            assert!(!selection.exists());
            if phase == AckPhase::Downstream {
                assert_eq!(
                    acks.as_slice(),
                    &[(AckPhase::Registration, ack.worker.clone())]
                );
            }
            acks.push((phase, ack.worker.clone())); // observation, not authority
            match (database, phase) {
                ("rf_registration_lost", AckPhase::Registration)
                | ("rf_lost", AckPhase::Downstream) => Err(Stop::Unconfirmed),
                ("rf_late", AckPhase::Downstream) => {
                    thread::sleep(Duration::from_nanos(
                        owner.cutoff_ns.saturating_sub(now_ns()),
                    ));
                    Ok(())
                }
                ("rf_closed", AckPhase::Downstream) => {
                    // Inject an out-of-band close record; compliant maintenance
                    // cannot acquire the gate here. The live re-read must refuse.
                    write_once(
                        &open_directory(&owner.root),
                        "closed-0",
                        &encode(&owner.run())?,
                    )
                }
                _ => Ok(()),
            }
        };
        let sink = |handoff: Handoff<'_>| {
            assert_eq!(failure, None);
            assert_eq!(owner.gate().unwrap_err(), Stop::Busy);
            assert_eq!(handoff.exact_plan, PLAN);
            assert_eq!(
                handoff.selection["invocation"],
                json!(owner.approved.invocation)
            );
            assert_eq!(
                handoff.selection["deployment"],
                json!(owner.approved.deployment)
            );
            assert_eq!(
                handoff.selection["plan_sha256"],
                blob_digest(handoff.exact_plan)
            );
            assert_eq!(handoff.selection["decoder_sha256"], owner.decoder_sha256);
            assert_eq!(handoff.selection["cutoff_ns"], owner.cutoff_ns);
            assert_eq!(
                handoff.selection["startup_budget"],
                json!({"renewal": 1, "claim": 1, "discovery": 0, "replay": 0, "acceptance": 1})
            );
            assert_eq!(handoff.selection["stage_bytes"], 4096);
            assert_eq!(handoff.selection["fds"], 32);
            assert_eq!(
                std_fs::read(&selection).unwrap(),
                encode(&handoff.selection).unwrap()
            );
            for (i, (end, peer)) in handoff.ends.0.into_iter().zip(&peers).enumerate() {
                assert_eq!(
                    net::sockopt::socket_type(&end).unwrap(),
                    [
                        SocketType::SEQPACKET,
                        SocketType::SEQPACKET,
                        SocketType::DGRAM
                    ][i]
                );
                assert_eq!(
                    net::send(&end, b"live", net::SendFlags::DONTWAIT).unwrap(),
                    4
                );
                let mut received = [0; 4];
                assert_eq!(
                    net::recv(peer, &mut received[..], net::RecvFlags::DONTWAIT)
                        .unwrap()
                        .1,
                    4
                );
                assert_eq!(&received, b"live");
            }
            handoff.selection["worker"].as_str().unwrap().to_owned()
        };
        let launch = || {
            owner.launch(
                &owner.approved,
                readiness(&owner),
                PLAN,
                ends,
                observe,
                sink,
            )
        };
        let result = if let Some(listener) = &listener {
            let result = withhold_readiness_ack(listener, &socket, launch);
            // The conversion to Instant samples conservatively before the
            // monotonic clock read; tolerate that small rounding difference.
            assert!(now_ns() + 10_000_000 >= owner.cutoff_ns);
            result
        } else {
            launch()
        };
        let worker = &acks[0].1;
        let downstream_dial = database != "rf_registration_lost";
        let downstream_commit = downstream_dial && database != "rf_wrong_generation";
        let downstream_ack = downstream_commit && database != "rf_wire_lost";
        assert_eq!(acks.len(), if downstream_ack { 2 } else { 1 });
        match failure {
            Some(stop) => assert_eq!(result, Err(stop)),
            None => assert_eq!(result, Ok(worker.to_owned())),
        }
        assert_eq!(selection.exists(), database == "postgres");
        if database != "postgres" {
            closed(&peers);
        }
        let written = std_fs::read(&debit).unwrap();
        if database == "postgres" {
            let old = base.join("cutover-checked/python-epochs/assignments-0/slot-0");
            let old: Value = serde_json::from_slice(&std_fs::read(old).unwrap()).unwrap();
            let new: Value = serde_json::from_slice(&written).unwrap();
            assert_ne!(old["commit"], new["commit"]);
            for shared in [
                "system_identifier",
                "database_oid",
                "database",
                "namespace",
                "incarnation",
            ] {
                assert_eq!(old["registration"][shared], new["registration"][shared]);
            }
            assert_eq!(owner.bounds.sql_starts_per_slot, JOINED_STARTS);
            assert_eq!(owner.bounds.slots, 1);
        }
        // Re-enter with only setup pins and a fresh local cutoff, not the
        // previous call stack's result or any in-memory spent flag.
        let owner = Owner {
            cutoff_ns: now_ns() + 5_000_000_000,
            ..owner
        };
        let (ends, peers) = pairs().unwrap();
        let duplicate = owner.launch(
            &owner.approved,
            readiness(&owner),
            PLAN,
            ends,
            no_ack,
            forbidden,
        );
        assert_eq!(
            duplicate,
            Err(if database == "rf_closed" {
                Stop::Refused
            } else {
                Stop::Spent
            })
        );
        closed(&peers);
        if let Some(listener) = &listener {
            assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        }
        assert_eq!(std_fs::read(&debit).unwrap(), written);
        let names = std_fs::read_dir(debit.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<std::collections::BTreeSet<_>>();
        let mut expected = ["plan".into(), "slot-0".into()]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>();
        if database == "postgres" {
            expected.insert("slot-0-selection".into());
        }
        assert_eq!(names, expected);

        let full_log = std_fs::read_to_string(&log).unwrap();
        let trace = &full_log[before..];
        let starts: Vec<_> = trace
            .lines()
            .filter(|line| line.contains("connection received:"))
            .collect();
        assert_eq!(starts.len(), if downstream_dial { 2 } else { 1 }, "{trace}");
        let pid = starts[0].split_whitespace().next().unwrap();
        let mut commits = vec![format!("{pid} LOG:  statement: COMMIT")];
        if downstream_dial {
            let downstream = starts[1].split_whitespace().next().unwrap();
            assert_ne!(pid, downstream);
            assert!(trace.contains(&format!(
                "{downstream} LOG:  connection authorized: user=rf_register database={database}"
            )));
            assert!(trace.contains(&format!(
                "{downstream} LOG:  statement: START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
            )));
            if downstream_commit {
                commits.push(format!("{downstream} LOG:  statement: COMMIT"));
            }
        }
        let writes: Vec<_> = trace
            .lines()
            .filter_map(|line| {
                let (sender, message) = line.split_once(" LOG:")?;
                let message = message.trim();
                let sql = message.strip_prefix("statement: ").or_else(|| {
                    message
                        .strip_prefix("execute ")?
                        .split_once(": ")
                        .map(|(_, sql)| sql)
                })?;
                let table = sql
                    .strip_prefix("INSERT INTO flow_native_v1.")?
                    .split([' ', '('])
                    .next()?;
                Some((sender, table))
            })
            .collect();
        assert_eq!(
            writes,
            [
                (pid, "invocation"),
                (pid, "preview_object_plan"),
                (pid, "worker")
            ]
        );
        assert_eq!(
            trace
                .lines()
                .filter(|line| line.ends_with("statement: COMMIT"))
                .collect::<Vec<_>>(),
            commits
        );
        let row = admin(&wire, database).query_one("
            SELECT i.run, i.revision, i.task, i.deadline_at_ms, i.state, w.logical_id, w.incarnation,
                   p.revision, convert_from(p.plan, 'UTF8'), (SELECT count(*) FROM flow_native_v1.attempt)
            FROM flow_native_v1.invocation i CROSS JOIN flow_native_v1.worker w
            CROSS JOIN flow_native_v1.preview_object_plan p", &[]).unwrap();
        let r = &owner.approved;
        for (col, expected) in [
            (0, &r.invocation.run),
            (1, &r.invocation.revision),
            (2, &r.invocation.task),
            (5, &r.invocation.task),
            (6, worker),
            (7, &r.invocation.revision),
        ] {
            assert_eq!(row.get::<_, String>(col), *expected);
        }
        assert_eq!(row.get::<_, i64>(3), r.task_cutoff_ms);
        assert_eq!(row.get::<_, String>(4), "ready");
        assert_eq!(
            serde_json::from_str::<Value>(&row.get::<_, String>(8)).unwrap(),
            json!({"outputs":{"produce":{"id":"json","version":1,"max_bytes":64}}})
        );
        assert_eq!(row.get::<_, i64>(9), 0);
        println!(
            "{database}: {} guarded starts, {} exact ACKs, one retained debit, release={}",
            starts.len(),
            acks.len(),
            selection.exists(),
        );
    }
}
