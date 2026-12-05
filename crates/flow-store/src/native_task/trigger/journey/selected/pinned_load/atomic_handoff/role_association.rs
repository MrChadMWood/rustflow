//! One protected deployment's association slot, not a runtime entry point.
use super::*;
use crate::native_task::sensor_held_reader::{SensorHeldPin, SensorPassPin, check_sensor_held_pin};
use rustix::{
    fs::OFlags,
    net::sockopt::socket_peercred,
    process::{Gid, Uid},
};
use std::{
    fs::{DirBuilder, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Write},
    os::unix::{
        fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
        net::{UnixListener, UnixStream},
        process::CommandExt,
    },
    path::PathBuf,
    process::{Child, ChildStdout, Stdio},
    time::Duration,
};

mod trusted_runtime;

// Same mapped deployment boundary as the protected split-role fixture.
const OWNER_UID: u32 = 0; // mapped to the invoking non-root host UID
const OPERATOR_UID: u32 = 2;
const RECEIPT_UID: u32 = 1;
const OTHER_UID: u32 = 3;
const GROUP: u32 = 1;
const ADAPTER: &str = "rustflow/private-orders-merge/v1";
const LIMIT: u64 = 96 * 1024;
const TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Original {
    deployment: Deployment,
    invocation: Invocation,
    recipe: String,
    intent: String,
    resource: String,
    attempt: String,
    epoch: i64,
    hold_generation: i64,
    required_pass: Option<SensorPassPin>,
}

impl Original {
    fn read(path: &Path, id: &InvocationId, required_pass: Option<SensorPassPin>) -> Self {
        let reader = SqliteTaskStore::open_sensor_fixture(path, true).unwrap();
        let invocation = read_invocation(&reader.conn, id)
            .unwrap()
            .unwrap()
            .invocation;
        let held = reader.inspect_held_consumption(id).unwrap().unwrap();
        let writes = &held.hold.writes;
        let [WriteScope::Resource(resource)] = writes.scopes() else {
            panic!("expected one resource");
        };
        assert_eq!(writes.namespace().as_str(), reader.deployment().namespace);
        assert_eq!(held.hold.summary.invocation, invocation.id);
        let recipe = reader
            .recover_planned_gated_consumption(
                id,
                held.intent.operation(),
                &held.intent.scope_digest(),
                writes,
            )
            .unwrap()
            .unwrap();
        Self {
            deployment: reader.deployment().clone(),
            invocation,
            recipe: recipe.canonical_json(),
            intent: held.intent.canonical_json(),
            resource: resource.as_str().to_owned(),
            attempt: held.hold.summary.attempt,
            epoch: held.hold.summary.epoch,
            hold_generation: held.hold.summary.generation,
            required_pass,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Association {
    original: Original,
    adapter: String,
    actor: String,
    operator_uid: u32,
    receipt_uid: u32,
    receipt_socket: PathBuf,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, tag = "status", content = "association")]
enum Record {
    Active(Association),
    Revoked(Association),
}

/// A single fixed, owner-private deployment config slot. Only the trusted
/// owner accesses the file and serializes issue, use and revocation. There is
/// no caller-selected path, login, registry, replacement or fallback.
struct Slot<'a>(&'a Path);

impl Slot<'_> {
    fn is_owner(&self) -> bool {
        rustix::process::geteuid().as_raw() == OWNER_UID
            && fs::symlink_metadata(self.0)
                .is_ok_and(|m| m.is_dir() && m.uid() == OWNER_UID && m.mode() & 0o7777 == 0o700)
    }

    fn read(&self) -> Option<Record> {
        if !self.is_owner() {
            return None;
        }
        let file = OpenOptions::new()
            .read(true)
            .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32)
            .open(self.0.join("association.json"))
            .ok()?;
        let m = file.metadata().ok()?;
        if !m.is_file() || m.uid() != OWNER_UID || m.mode() & 0o7777 != 0o600 {
            return None;
        }
        let mut raw = Vec::new();
        file.take(LIMIT + 1).read_to_end(&mut raw).ok()?;
        if raw.len() as u64 > LIMIT {
            return None;
        }
        serde_json::from_slice(&raw).ok()
    }

    fn persist(&self, record: &Record, replace: bool) -> io::Result<()> {
        if !self.is_owner() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let raw = serde_json::to_vec(record)?;
        if raw.len() as u64 > LIMIT {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let path = self.0.join("association.json");
        let pending = self.0.join("pending");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&pending)?;
        let result = (|| {
            file.write_all(&raw)?;
            file.sync_all()?;
            if replace {
                fs::rename(&pending, &path)?;
            } else {
                // Install once and never revive a revoked or unreadable slot.
                fs::hard_link(&pending, &path)?;
                fs::remove_file(&pending)?;
            }
            File::open(self.0)?.sync_all()
        })();
        if result.is_err() {
            let _ = fs::remove_file(pending);
        }
        result
    }

    fn issue(&self, original: &Original, selected: Association) -> io::Result<()> {
        if original != &selected.original
            || selected.adapter != ADAPTER
            || StableKey::new(&selected.actor).is_err()
            || !selected.receipt_socket.is_absolute()
            || !selected.receipt_socket.components().all(|part| {
                matches!(
                    part,
                    std::path::Component::RootDir | std::path::Component::Normal(_)
                )
            })
            || rustix::net::SocketAddrUnix::new(&selected.receipt_socket).is_err()
            || matches!(selected.operator_uid, OWNER_UID | u32::MAX)
            || matches!(selected.receipt_uid, OWNER_UID | u32::MAX)
            || selected.operator_uid == selected.receipt_uid
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.persist(&Record::Active(selected), false)
    }

    fn revoke(&self, expected: &Association) -> io::Result<()> {
        if self.read() != Some(Record::Active(expected.clone())) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.persist(&Record::Revoked(expected.clone()), true)
    }

    fn permits(&self, stream: &UnixStream, original: &Original, offer: &Association) -> bool {
        matches!(self.read(), Some(Record::Active(selected))
            if selected.original == *original && &selected == offer
                && is_peer(stream, selected.operator_uid))
    }
}

fn is_peer(stream: &UnixStream, expected: u32) -> bool {
    socket_peercred(stream).is_ok_and(|cred| cred.uid.as_raw() == expected)
}

pub(super) fn accept(listener: &UnixListener) -> UnixStream {
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    let mut ready = [PollFd::new(listener, PollFlags::IN)];
    assert_eq!(
        poll(
            &mut ready,
            Some(&Timespec {
                tv_sec: 3,
                tv_nsec: 0
            })
        )
        .unwrap(),
        1
    );
    let (stream, _) = listener.accept().unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream
}

pub(super) fn bind(path: &Path) -> UnixListener {
    let listener = UnixListener::bind(path).unwrap();
    // setgid parent gives the existing split-role shared group.
    fs::set_permissions(path, fs::Permissions::from_mode(0o660)).unwrap();
    listener
}

pub(super) fn endpoint_dir(path: &Path, uid: u32) {
    let dir = path.parent().unwrap();
    if !dir.exists() {
        DirBuilder::new().mode(0o700).create(dir).unwrap();
    }
    rustix::fs::chown(dir, Some(Uid::from_raw(uid)), Some(Gid::from_raw(GROUP))).unwrap();
    fs::set_permissions(dir, fs::Permissions::from_mode(0o2710)).unwrap();
}

fn child(uid: u32, mode: &str, owner_socket: &Path, receipt_socket: &Path) -> Command {
    let (_, module) = module_path!().split_once("::").unwrap();
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    cmd.uid(uid)
        .gid(GROUP)
        .args([
            "--ignored",
            "--exact",
            &format!("{module}::peer_process"),
            "--nocapture",
        ])
        .env("SENSOR_ROLE_MODE", mode)
        .env("SENSOR_ROLE_OWNER", owner_socket)
        .env("SENSOR_ROLE_RECEIPT", receipt_socket)
        .env("RUST_TEST_THREADS", "1");
    cmd
}

// All role children are test-only probes, not a destination protocol. The
// owner sends a one-byte decision; no request or receipt bytes reach a peer.
#[test]
#[ignore = "private mapped-role subprocess of the owner association fixture"]
fn peer_process() {
    assert_eq!(
        fs::read_to_string("/merge-fixture").unwrap(),
        "sensor association\n"
    );
    let owner = PathBuf::from(std::env::var_os("SENSOR_ROLE_OWNER").unwrap());
    let receipt = PathBuf::from(std::env::var_os("SENSOR_ROLE_RECEIPT").unwrap());
    let mode = std::env::var("SENSOR_ROLE_MODE").unwrap();
    if matches!(mode.as_str(), "owner" | "receipt" | "impostor") {
        let listener = bind(if mode == "receipt" { &receipt } else { &owner });
        println!("SENSOR_PEER_READY");
        let mut conn = accept(&listener);
        if mode == "owner" {
            assert_eq!(rustix::process::geteuid().as_raw(), OWNER_UID);
            let db = PathBuf::from(std::env::var_os("SENSOR_ROLE_DB").unwrap());
            let retained = PathBuf::from(std::env::var_os("SENSOR_ROLE_CONFIG").unwrap());
            // The fixed native invocation is selected independently of the
            // offer. Both inputs use test-only subprocess transport.
            let id = serde_json::from_str(&std::env::var("SENSOR_ROLE_ROOT").unwrap()).unwrap();
            let pass = serde_json::from_str(&std::env::var("SENSOR_ROLE_PASS").unwrap()).unwrap();
            let offer = serde_json::from_str(&std::env::var("SENSOR_ROLE_OFFER").unwrap()).unwrap();
            let allow = Slot(&retained).permits(&conn, &Original::read(&db, &id, pass), &offer);
            conn.write_all(&[u8::from(allow)]).unwrap();
        } else {
            assert!(is_peer(&conn, OPERATOR_UID));
        }
        let mut byte = [0];
        // The waiting owner keeps the use serialized through disconnect.
        assert_eq!(
            conn.read(&mut byte).unwrap(),
            0,
            "probe sent payload to peer"
        );
        println!("SENSOR_PEER_EMPTY");
        return;
    }
    assert_eq!(mode, "operator");
    let mut conn = UnixStream::connect(&owner).unwrap();
    conn.set_read_timeout(Some(TIMEOUT)).unwrap();
    if !is_peer(&conn, OWNER_UID) {
        println!("SENSOR_PEER owner-refused");
        return;
    }
    let mut decision = [0];
    conn.read_exact(&mut decision).unwrap();
    let result = match decision {
        [0] => "association-refused",
        [1] => {
            let peer = UnixStream::connect(receipt).unwrap();
            if is_peer(&peer, RECEIPT_UID) {
                "associated"
            } else {
                "receipt-refused"
            }
        }
        _ => panic!("unexpected owner decision"),
    };
    println!("SENSOR_PEER {result}");
}

struct RunningPeer(Child, BufReader<ChildStdout>);

impl RunningPeer {
    fn start(cmd: Command) -> Self {
        Self::start_ready(cmd, "SENSOR_PEER_READY")
    }

    fn start_ready(mut cmd: Command, marker: &str) -> Self {
        let mut child = cmd.stdout(Stdio::piped()).spawn().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let mut peer = Self(child, output);
        peer.await_ready(marker);
        peer
    }

    fn await_ready(&mut self, marker: &str) {
        loop {
            let mut line = String::new();
            assert_ne!(
                self.1.read_line(&mut line).unwrap(),
                0,
                "peer did not start"
            );
            if line.trim_end().ends_with(marker) {
                return;
            }
        }
    }

    fn finish(mut self) {
        let mut output = String::new();
        self.1.read_to_string(&mut output).unwrap();
        assert!(self.0.wait().unwrap().success(), "{output}");
        assert!(
            output.lines().any(|line| line == "SENSOR_PEER_EMPTY"),
            "{output}"
        );
    }
}

impl Drop for RunningPeer {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn check_peer_report(output: std::process::Output, expected: &str) {
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(
        stdout
            .lines()
            .filter_map(|s| s.split_once("SENSOR_PEER ").map(|(_, result)| result))
            .collect::<Vec<_>>(),
        [expected],
        "{stdout}"
    );
}

pub(super) fn check(
    db: &Path,
    root: &Invocation,
    load: Load<'_>,
    correction: &ExactCaptureRequest,
) {
    // Independent owner input from the exact original admission, not a
    // caller offer or whatever evidence is present at the time of lookup.
    let pass = load.required_check.map(|slot| SensorPassPin {
        slot: slot.clone(),
        evaluation_commit: exact_version::PASS.into(),
    });
    let original = Original::read(db, &root.id, pass.clone());
    assert_eq!(&original.invocation, root);
    assert_eq!(&original.deployment, load.deployment);
    assert_eq!(original.recipe, load.recipe.canonical_json());
    assert_eq!(original.intent, load.intent.canonical_json());
    assert_eq!(original.resource, "warehouse");
    let initial = SqliteTaskStore::open_sensor_fixture(db, true).unwrap();
    let held = initial.inspect_held_consumption(&root.id).unwrap().unwrap();
    assert_eq!(counts(&initial, &root.id), (1, 1, 1, 1));
    drop(initial);
    let mut pin = SensorHeldPin {
        deployment: load.deployment,
        invocation: root,
        recipe: load.recipe,
        intent: load.intent,
        writes: load.admission.writes(),
        attempt: &original.attempt,
        epoch: original.epoch,
        hold_generation: original.hold_generation,
        required_pass: pass.as_ref(),
    };
    assert!(check_sensor_held_pin(db, &pin).is_ok());
    pin.recipe = correction;
    assert!(matches!(
        check_sensor_held_pin(db, &pin),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let crossed = Deployment {
        incarnation: "unapproved-incarnation".to_owned(),
        ..load.deployment.clone()
    };
    pin.recipe = load.recipe;
    pin.deployment = &crossed;
    assert!(matches!(
        check_sensor_held_pin(db, &pin),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));

    let scratch = Scratch::new("association");
    let network = scratch.path().join("n");
    fs::create_dir(&network).unwrap();
    fs::set_permissions(scratch.path(), fs::Permissions::from_mode(0o711)).unwrap();
    fs::set_permissions(&network, fs::Permissions::from_mode(0o711)).unwrap();
    let retained = scratch.path().join("config");
    DirBuilder::new().mode(0o700).create(&retained).unwrap();
    let owner_socket = network.join("o/s");
    let receipt_socket = network.join("r/s");
    let approved = Association {
        original: original.clone(),
        adapter: ADAPTER.to_owned(),
        actor: "sensor-operator".to_owned(),
        operator_uid: OPERATOR_UID,
        receipt_uid: RECEIPT_UID,
        receipt_socket: receipt_socket.clone(),
    };
    let run = |offer: &Association, uid, expected| {
        // A fresh owner process reopens both the slot and the native reader.
        let mut owner = child(OWNER_UID, "owner", &owner_socket, &receipt_socket);
        owner
            .env("SENSOR_ROLE_DB", db)
            .env("SENSOR_ROLE_CONFIG", &retained)
            .env("SENSOR_ROLE_ROOT", serde_json::to_string(&root.id).unwrap())
            .env("SENSOR_ROLE_PASS", serde_json::to_string(&pass).unwrap())
            .env("SENSOR_ROLE_OFFER", serde_json::to_string(offer).unwrap());
        let owner = RunningPeer::start(owner);
        check_peer_report(
            child(uid, "operator", &owner_socket, &receipt_socket)
                .output()
                .unwrap(),
            expected,
        );
        owner.finish();
        fs::remove_file(&owner_socket).unwrap();
    };
    endpoint_dir(&owner_socket, OWNER_UID);
    run(&approved, OPERATOR_UID, "association-refused"); // exact, no owner record
    Slot(&retained).issue(&original, approved.clone()).unwrap();

    endpoint_dir(&receipt_socket, RECEIPT_UID);
    let receipt = RunningPeer::start(child(
        RECEIPT_UID,
        "receipt",
        &owner_socket,
        &receipt_socket,
    ));
    run(&approved, OPERATOR_UID, "associated");
    receipt.finish();
    fs::remove_file(&receipt_socket).unwrap();

    endpoint_dir(&owner_socket, OTHER_UID);
    let fake = RunningPeer::start(child(OTHER_UID, "impostor", &owner_socket, &receipt_socket));
    check_peer_report(
        child(OPERATOR_UID, "operator", &owner_socket, &receipt_socket)
            .output()
            .unwrap(),
        "owner-refused",
    );
    fake.finish();
    fs::remove_file(&owner_socket).unwrap();
    endpoint_dir(&owner_socket, OWNER_UID);

    endpoint_dir(&receipt_socket, OTHER_UID);
    let fake = RunningPeer::start(child(OTHER_UID, "receipt", &owner_socket, &receipt_socket));
    run(&approved, OPERATOR_UID, "receipt-refused");
    fake.finish();
    fs::remove_file(&receipt_socket).unwrap();

    run(&approved, OTHER_UID, "association-refused"); // same original, wrong operator
    for change in [
        |a: &mut Association| a.original.invocation.definition = blob_digest(b"other Definition"),
        |a: &mut Association| a.original.invocation.id.revision = "other".to_owned(),
        |a: &mut Association| a.original.deployment.incarnation = "other".to_owned(),
        |a: &mut Association| a.original.hold_generation += 1,
        |a: &mut Association| a.original.intent = "{}".to_owned(),
        |a: &mut Association| a.original.resource = "other".to_owned(),
        |a: &mut Association| a.adapter = "other".to_owned(),
        |a: &mut Association| a.actor = "other".to_owned(),
        |a: &mut Association| a.operator_uid = OTHER_UID,
        |a: &mut Association| a.receipt_uid = OTHER_UID,
        |a: &mut Association| a.receipt_socket.set_file_name("other"),
    ] {
        let mut altered = approved.clone();
        change(&mut altered);
        run(&altered, OPERATOR_UID, "association-refused");
        assert!(Slot(&retained).revoke(&altered).is_err());
    }
    let mut altered = approved.clone();
    altered.original.recipe = correction.canonical_json();
    assert_ne!(altered.original.recipe, original.recipe);
    run(&altered, OPERATOR_UID, "association-refused");
    assert!(Slot(&retained).issue(&original, altered).is_err());

    if std::env::var_os("RUSTFLOW_TEST_SENSOR_HELD_LOOKUP").is_some() {
        trusted_runtime::check(db, &retained, &owner_socket, &approved, correction);
    } else {
        Slot(&retained).revoke(&approved).unwrap();
    }
    assert_eq!(
        Slot(&retained).read(),
        Some(Record::Revoked(approved.clone()))
    );
    run(&approved, OPERATOR_UID, "association-refused");
    assert!(Slot(&retained).issue(&original, approved.clone()).is_err());
    run(&approved, OPERATOR_UID, "association-refused");

    let reopened = SqliteTaskStore::open_sensor_fixture(db, true).unwrap();
    assert_eq!(Original::read(db, &root.id, pass), original);
    assert_eq!(counts(&reopened, &root.id), (1, 1, 1, 1));
    assert_eq!(
        reopened.inspect_held_consumption(&root.id).unwrap(),
        Some(held)
    );
    assert_eq!(
        reopened
            .lookup_consumption_reconciliation(&root.id)
            .unwrap(),
        None
    );
    assert_eq!(
        reopened
            .consumed_input(load.intent.scope(), &load.intent.inputs()[0])
            .unwrap(),
        None
    );
    assert_eq!(reopened.checkpoint(SOURCE).unwrap().revision, 3);
    assert!(!receipt_socket.exists());
    println!(
        "SENSOR_OWNER_ASSOCIATION definition={} attempt={} generation={} exact=associated wrong_owner_operator_receipt_config=refused revoked=refused original_hold=unchanged",
        root.definition, original.attempt, original.hold_generation,
    );
}
