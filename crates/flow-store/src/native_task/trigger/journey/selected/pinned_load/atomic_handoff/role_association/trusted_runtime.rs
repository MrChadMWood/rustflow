//! Black-box integration of the separately built private example on this
//! fixture's original native hold, not a test-only reimplementation of it.
use super::*;
use crate::native_task::FORMAT_VERSION;
use flow_model::native_consumption::{ConsumptionConfirmation, ProtectedConsumptionIntent};
use serde_json::{Value, json};
use std::process::Output;

const AUTHORITY: &str = "SENSOR_HELD_AUTHORITY_REFUSED";
const UNCONFIRMED: &str = "SENSOR_HELD_RECEIPT_UNCONFIRMED";

fn private_file(path: &Path, uid: u32, value: &Value) {
    fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    rustix::fs::chown(path, Some(Uid::from_raw(uid)), Some(Gid::from_raw(GROUP))).unwrap();
}

fn process(binary: &Path, uid: u32, mode: &str, cfg: &Path) -> Command {
    let mut command = Command::new(binary);
    command.uid(uid).gid(GROUP).arg(mode).arg(cfg);
    command
}

fn expect_error(result: &Output, expected: &str) {
    assert!(!result.status.success(), "{result:?}");
    assert!(result.stdout.is_empty(), "{result:?}");
    assert_eq!(
        String::from_utf8_lossy(&result.stderr).trim(),
        format!("sensor-held-lookup: {expected}")
    );
}

fn decoy_receipt(socket: &Path) -> UnixListener {
    let listener = bind(socket);
    // File and parent have the exact approved UID/mode, but the kernel
    // connection reports the supervisor UID. No request may leak to it.
    rustix::fs::chown(
        socket,
        Some(Uid::from_raw(RECEIPT_UID)),
        Some(Gid::from_raw(GROUP)),
    )
    .unwrap();
    listener.set_nonblocking(true).unwrap();
    listener
}

fn changed_copy(db: &Path, scratch: &Path, name: &str, change: &str) -> PathBuf {
    // The fixture stopped every writer before invoking the runtime.
    let wal = db.with_file_name("sensor.sqlite-wal");
    assert!(!wal.exists() || fs::metadata(&wal).unwrap().len() == 0);
    let copy = scratch.join(name);
    fs::copy(db, &copy).unwrap();
    let conn = rusqlite::Connection::open(&copy).unwrap();
    conn.execute_batch(change).unwrap();
    copy
}

fn change_attachment(path: &Path, trigger: &str, update: impl FnOnce(&rusqlite::Connection)) {
    let mut conn = rusqlite::Connection::open(path).unwrap();
    let tx = conn.transaction().unwrap();
    let ddl: String = tx
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE name = ?1",
            [trigger],
            |r| r.get(0),
        )
        .unwrap();
    tx.execute_batch(&format!("DROP TRIGGER {trigger}"))
        .unwrap();
    update(&tx);
    // Restore the exact schema on this disposable copy: the reader must
    // refuse the evidence itself, not a missing schema object.
    tx.execute_batch(&ddl).unwrap();
    tx.commit().unwrap();
}

fn refuse_check_evidence(
    db: &Path,
    records: &Path,
    issued: &Path,
    approved: &Association,
    refuse: impl Fn(&Path, &Path, &Association, u32),
) {
    let Some(pass) = &approved.original.required_pass else {
        return;
    };
    let check_hold = |path: &Path| {
        let reader = SqliteTaskStore::open_sensor_fixture(path, true).unwrap();
        let hold = reader
            .inspect_held_consumption(&approved.original.invocation.id)
            .unwrap()
            .unwrap();
        assert_eq!(hold.hold.summary.attempt, approved.original.attempt);
        assert_eq!(
            hold.hold.summary.generation,
            approved.original.hold_generation
        );
    };
    let substitute = |commit: &str| {
        let mut different = approved.clone();
        different
            .original
            .required_pass
            .as_mut()
            .unwrap()
            .evaluation_commit = commit.into();
        different
    };
    // Even an applicable PASS for the same slot cannot replace the original.
    let alternate = substitute(exact_version::OTHER_PASS);
    refuse(db, issued, &alternate, OPERATOR_UID);
    Slot(records)
        .persist(&Record::Active(alternate.clone()), true)
        .unwrap();
    refuse(db, records, &alternate, OPERATOR_UID);

    let missing = changed_copy(db, issued, "missing-check-bundle", "");
    let conn = rusqlite::Connection::open(&missing).unwrap();
    assert_eq!(
        conn.execute(
            "UPDATE accepted SET bundle = NULL, bundled = 0 WHERE commit_id = ?1",
            [&pass.evaluation_commit],
        )
        .unwrap(),
        1
    );
    drop(conn);
    check_hold(&missing);
    refuse(&missing, issued, approved, OPERATOR_UID);

    let unattached = changed_copy(db, issued, "missing-check-attachment", "");
    change_attachment(&unattached, "sensor_root_check_no_delete", |conn| {
        assert_eq!(
            conn.execute("DELETE FROM sensor_root_check", []).unwrap(),
            1
        );
    });
    check_hold(&unattached);
    refuse(&unattached, issued, approved, OPERATOR_UID);
    let mut omitted = approved.clone();
    omitted.original.required_pass = None;
    Slot(records)
        .persist(&Record::Active(omitted.clone()), true)
        .unwrap();
    // A missing row plus an apparently unchecked association cannot strip
    // the CHECK policy committed in the original accepted request key.
    refuse(&unattached, records, &omitted, OPERATOR_UID);

    for commit in [
        exact_version::FAIL,
        exact_version::WRONG_CONTRACT,
        exact_version::CORRECTED_PASS,
    ] {
        // Even the same modified attachment and association do not turn an
        // accepted wrong verdict/contract/version into evidence for this slot.
        let changed = changed_copy(db, issued, commit, "");
        change_attachment(&changed, "sensor_root_check_no_update", |conn| {
            assert_eq!(
                conn.execute(
                    "UPDATE sensor_root_check SET evaluation_commit = ?1",
                    [commit]
                )
                .unwrap(),
                1
            );
        });
        check_hold(&changed);
        let altered = substitute(commit);
        Slot(records)
            .persist(&Record::Active(altered.clone()), true)
            .unwrap();
        refuse(&changed, records, &altered, OPERATOR_UID);
    }
}

pub(super) fn check(
    db: &Path,
    slot: &Path,
    owner_socket: &Path,
    approved: &Association,
    correction: &ExactCaptureRequest,
) {
    let binary = std::env::var_os("RUSTFLOW_TEST_SENSOR_HELD_LOOKUP").unwrap();
    let binary = Path::new(&binary);
    let sidecar = Path::new("/sidecar");
    assert_eq!(binary, Path::new("/sensor-held-lookup"));
    assert!(binary.is_file() && sidecar.is_file());
    let original = &approved.original;
    let scratch = slot.parent().unwrap();
    let operator_config = scratch.join("operator.json");
    let owner_config = scratch.join("owner.json");
    let receipt_config = scratch.join("receipt.json");
    let receipt_socket = &approved.receipt_socket;
    let native_before = fs::read(db).unwrap();

    let run = |path: &Path, record: &Path, offer: &Association, uid, owner_ok| {
        // Re-provision only the disposable input config, never the native DB.
        private_file(
            &operator_config,
            uid,
            &json!({"owner_socket": owner_socket, "offer": offer}),
        );
        private_file(
            &owner_config,
            OWNER_UID,
            &json!({"native_db": path, "slot": record, "owner_socket": owner_socket}),
        );
        let mut owner_command = process(binary, OWNER_UID, "owner", &owner_config);
        owner_command.stderr(Stdio::piped());
        let mut owner = RunningPeer::start_ready(owner_command, "ready");
        let lookup = process(binary, uid, "lookup", &operator_config)
            .output()
            .unwrap();
        let mut tail = String::new();
        owner.1.read_to_string(&mut tail).unwrap();
        let mut owner_err = String::new();
        owner
            .0
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut owner_err)
            .unwrap();
        assert_eq!(
            owner.0.wait().unwrap().success(),
            owner_ok,
            "{tail} {owner_err} {lookup:?}"
        );
        assert!(!owner_socket.exists());
        if owner_ok {
            assert_eq!(
                serde_json::from_str::<Value>(&tail).unwrap()["status"],
                "owner-checked"
            );
        } else {
            assert!(tail.is_empty());
            assert_eq!(owner_err.trim(), format!("sensor-held-lookup: {AUTHORITY}"));
        }
        lookup
    };
    endpoint_dir(receipt_socket, RECEIPT_UID);
    let decoy = decoy_receipt(receipt_socket);
    let refuse = |path: &Path, record: &Path, offer: &Association, uid| {
        expect_error(&run(path, record, offer, uid, false), AUTHORITY);
        assert_eq!(
            decoy.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    };
    let missing = scratch.join("no-record");
    DirBuilder::new().mode(0o700).create(&missing).unwrap();
    refuse(db, &missing, approved, OPERATOR_UID);
    // Same exact operands, independently invalid native deployments/schemas.
    let stock_version = format!("PRAGMA user_version={FORMAT_VERSION}");
    for (name, change) in [
        ("inactive", "UPDATE deployment SET active=0"),
        (
            "crossed",
            "UPDATE deployment SET incarnation='other-incarnation'",
        ),
        ("stock-version", &stock_version),
        ("missing-schema", "DROP TRIGGER sensor_acceptance_no_update"),
    ] {
        let wrong = changed_copy(db, slot, name, change);
        refuse(&wrong, slot, approved, OPERATOR_UID);
    }
    // Even an offer equal to an issued record cannot override native pins.
    let separate = scratch.join("wrong-record");
    DirBuilder::new().mode(0o700).create(&separate).unwrap();
    let crossed = changed_copy(
        db,
        slot,
        "activated-copy",
        "INSERT INTO deployment_history (incarnation, generation_floor) VALUES ('new-authority', 3);
         UPDATE deployment SET incarnation = 'new-authority'",
    );
    let mut repinned = approved.clone();
    repinned.original.deployment.incarnation = "new-authority".to_owned();
    Slot(&separate)
        .persist(&Record::Active(repinned.clone()), true)
        .unwrap();
    // Authenticating a new active deployment is not enough: the original
    // attempt still belongs to the old incarnation.
    refuse(&crossed, &separate, &repinned, OPERATOR_UID);
    for change in [
        |a: &mut Association| a.original.hold_generation += 1,
        |a: &mut Association| a.original.invocation.definition = blob_digest(b"wrong definition"),
    ] {
        let mut wrong = approved.clone();
        change(&mut wrong);
        Slot(&separate)
            .persist(&Record::Active(wrong.clone()), true)
            .unwrap();
        refuse(db, &separate, &wrong, OPERATOR_UID);
    }
    let mut wrong = approved.clone();
    wrong.original.recipe = correction.canonical_json();
    Slot(&separate)
        .persist(&Record::Active(wrong.clone()), true)
        .unwrap();
    refuse(db, &separate, &wrong, OPERATOR_UID);
    refuse_check_evidence(db, &separate, slot, approved, refuse);
    let mut wrong_role = approved.clone();
    wrong_role.operator_uid = OTHER_UID;
    refuse(db, slot, &wrong_role, OTHER_UID);
    let mut wrong_actor = approved.clone();
    wrong_actor.actor = "other-actor".to_owned();
    refuse(db, slot, &wrong_actor, OPERATOR_UID);
    // A wrong owner account cannot receive the offer, even when the
    // supervisor gives its listening socket the legitimate filesystem pin.
    endpoint_dir(owner_socket, OTHER_UID);
    let false_owner =
        RunningPeer::start(child(OTHER_UID, "impostor", owner_socket, receipt_socket));
    endpoint_dir(owner_socket, OWNER_UID);
    rustix::fs::chown(
        owner_socket,
        Some(Uid::from_raw(OWNER_UID)),
        Some(Gid::from_raw(GROUP)),
    )
    .unwrap();
    expect_error(
        &process(binary, OPERATOR_UID, "lookup", &operator_config)
            .output()
            .unwrap(),
        AUTHORITY,
    );
    false_owner.finish();
    fs::remove_file(owner_socket).unwrap();
    assert_eq!(
        decoy.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    expect_error(&run(db, slot, approved, OPERATOR_UID, true), UNCONFIRMED);
    let mut attempted = accept(&decoy);
    assert_eq!(
        attempted.read(&mut [0]).unwrap(),
        0,
        "sent payload to a wrong UID"
    );
    drop(decoy);
    fs::remove_file(receipt_socket).unwrap();

    // Provision only a disposable synthetic retained receipt; nothing invokes
    // the destination writer or claims that the sensor effect actually ran.
    let intent = ProtectedConsumptionIntent::parse_retained(
        &original.intent,
        &original.deployment.namespace,
    )
    .unwrap();
    let roles = RolesForBinding {
        operator_uid: approved.operator_uid,
        receipt_uid: approved.receipt_uid,
        receipt_socket,
    };
    let confirmation = ConsumptionConfirmation::for_intent(
        &intent,
        &blob_digest(format!("{ADAPTER}\0{}\0{}", intent.canonical_json(), 0).as_bytes()),
        0,
    )
    .unwrap();
    let identity = blob_digest(
        &serde_json::to_vec(&(
            "rustflow/private-orders-merge-binding/v2",
            ADAPTER,
            &original.deployment,
            &original.invocation.id,
            &original.intent,
            &original.resource,
            // The existing binding serializes its role struct in field order.
            &roles,
        ))
        .unwrap(),
    );
    // The stock sidecar's independent native binding check would not accept
    // the catalog Definition even if its stock-format opener were bypassed.
    assert_ne!(original.invocation.definition, identity);
    let dir = scratch.join("merge");
    DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let merge = dir.join("orders.db");
    let conn = rusqlite::Connection::open(&merge).unwrap();
    conn.execute_batch(
        "CREATE TABLE merge_binding (singleton INTEGER PRIMARY KEY, identity TEXT);
         CREATE TABLE receipts (operation TEXT PRIMARY KEY, confirmation TEXT NOT NULL);",
    )
    .unwrap();
    conn.execute("INSERT INTO merge_binding VALUES (1, ?1)", [&identity])
        .unwrap();
    drop(conn);
    for path in [&dir, &merge] {
        rustix::fs::chown(
            path,
            Some(Uid::from_raw(OPERATOR_UID)),
            Some(Gid::from_raw(GROUP)),
        )
        .unwrap();
    }
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o2750)).unwrap();
    fs::set_permissions(&merge, fs::Permissions::from_mode(0o640)).unwrap();
    private_file(
        &receipt_config,
        RECEIPT_UID,
        &json!({
            "merge_db": merge,
            "binding": {
                "version": 2, "namespace": original.deployment.namespace, "incarnation": original.deployment.incarnation,
                "run": original.invocation.id.run, "revision": original.invocation.id.revision, "task": original.invocation.id.task,
                "intent": original.intent, "roles": roles,
                "destination": json!({"adapter": ADAPTER, "destination_scope": intent.scope_digest(), "resource": original.resource}).to_string(),
            }
        }),
    );
    let merge_without_receipt = fs::read(&merge).unwrap();
    let mut missing_receipt = RunningPeer::start_ready(
        process(sidecar, RECEIPT_UID, "serve-receipt", &receipt_config),
        "ready",
    );
    expect_error(&run(db, slot, approved, OPERATOR_UID, true), UNCONFIRMED);
    assert!(!missing_receipt.0.wait().unwrap().success());
    assert_eq!(fs::read(&merge).unwrap(), merge_without_receipt);

    let conn = rusqlite::Connection::open(&merge).unwrap();
    conn.execute(
        "INSERT INTO receipts VALUES (?1, ?2)",
        [intent.operation(), &confirmation.canonical_json()],
    )
    .unwrap();
    drop(conn);
    let merge_before = fs::read(&merge).unwrap();
    let mut receipt = RunningPeer::start_ready(
        process(sidecar, RECEIPT_UID, "serve-receipt", &receipt_config),
        "ready",
    );
    let exact = run(db, slot, approved, OPERATOR_UID, true);
    assert!(exact.status.success(), "{exact:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&exact.stdout).unwrap(),
        json!({
            "version": 1, "status": "original-receipt-observed", "definition": original.invocation.definition,
            "attempt": original.attempt, "hold_generation": original.hold_generation,
            "confirmation": confirmation.canonical_json(),
        })
    );
    assert!(receipt.0.wait().unwrap().success());
    // Reopen the exact same authority slot, now revoked, with all the same
    // native, operator and receipt operands.
    Slot(slot).revoke(approved).unwrap();
    let revoked_decoy = decoy_receipt(receipt_socket);
    expect_error(&run(db, slot, approved, OPERATOR_UID, false), AUTHORITY);
    assert_eq!(
        revoked_decoy.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    drop(revoked_decoy);
    fs::remove_file(receipt_socket).unwrap();

    assert_eq!(fs::read(db).unwrap(), native_before);
    assert_eq!(fs::read(&merge).unwrap(), merge_before);
    println!(
        "SENSOR_HELD_RUNTIME exact_definition={} attempt={} generation={} original_pass={} real_receipt=absent synthetic_receipt=observed authority_refusals=no_receipt_dial wrong_receipt_uid=no_payload native_and_destination_db=unchanged",
        original.invocation.definition,
        original.attempt,
        original.hold_generation,
        original
            .required_pass
            .as_ref()
            .map_or("not-required", |pass| pass.evaluation_commit.as_str()),
    );
}

#[derive(Serialize)]
struct RolesForBinding<'a> {
    operator_uid: u32,
    receipt_uid: u32,
    receipt_socket: &'a Path,
}
