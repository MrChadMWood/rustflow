//! Negative entry probe against the unchanged sidecar and the original held
//! sensor root. A syntactically valid role offer is deliberately not a
//! provisioned mapping or authority to contact an endpoint.
use super::*;
use rustix::fs::inotify;
use serde_json::json;
use std::{
    mem::MaybeUninit,
    os::unix::{fs::OpenOptionsExt, net::SocketAddr},
    path::PathBuf,
    process::Command,
};

const ADAPTER: &str = "rustflow/private-orders-merge/v1";

// The sidecar's v2 digest uses this JSON field order. These are fixture
// operands for comparing two identities, not claims about a peer's custody.
#[derive(Serialize)]
struct OfferedRoles {
    operator_uid: u32,
    receipt_uid: u32,
    receipt_socket: PathBuf,
}

pub(super) fn check(binary: &Path, path: &Path, root: &Invocation, load: Load<'_>) {
    let id = &root.id;
    let dir = path.parent().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    assert!(!matches!(uid, 0 | u32::MAX));
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    let roles = OfferedRoles {
        operator_uid: uid,
        receipt_uid: if uid == 42_000 { 42_001 } else { 42_000 },
        receipt_socket: dir.join("r"),
    };
    assert!(
        SocketAddr::from_pathname(&roles.receipt_socket).is_ok(),
        "use a shorter private TMPDIR"
    );
    let writes = load.admission.writes();
    let [WriteScope::Resource(resource)] = writes.scopes() else {
        panic!("expected the original singleton destination write");
    };
    let operation = load.intent.operation();
    let scope = load.intent.scope_digest();
    let intent = load.intent.canonical_json();
    let recipe = load.recipe.canonical_json();
    let identity = blob_digest(
        &serde_json::to_vec(&(
            "rustflow/private-orders-merge-binding/v2",
            ADAPTER,
            load.deployment,
            id,
            &intent,
            resource.as_str(),
            &roles,
        ))
        .unwrap(),
    );
    let binding = json!({
        "version": 2, "namespace": load.deployment.namespace, "incarnation": load.deployment.incarnation,
        "run": id.run, "revision": id.revision, "task": id.task, "intent": intent,
        "destination": json!({
            "adapter": ADAPTER, "destination_scope": scope, "resource": resource.as_str(),
        }).to_string(),
        "roles": roles,
    });

    assert!(matches!(
        SqliteTaskStore::open(path),
        Err(CommandError::Format)
    ));
    let reader = SqliteTaskStore::open_sensor_fixture(path, true).unwrap();
    let format: i32 = reader
        .conn
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(format, 77);
    // This second mismatch is observed through the format-checked fixture
    // reader. The stock sidecar itself never reaches its Definition check.
    let retained_root = read_invocation(&reader.conn, id)
        .unwrap()
        .unwrap()
        .invocation;
    assert_eq!(&retained_root, root);
    assert_ne!(retained_root.definition, identity);
    assert_eq!(
        reader
            .recover_planned_gated_consumption(id, operation, &scope, writes)
            .unwrap()
            .as_ref(),
        Some(load.recipe)
    );
    let held = reader.inspect_held_consumption(id).unwrap().unwrap();
    assert_eq!(&held.intent, load.intent);
    assert_eq!(&held.hold.writes, writes);
    let attempt = &held.hold.summary;
    drop(reader);

    // No writer/endpoint is provisioned. The sidecar must refuse entry on
    // this exact private native DB, not produce an acceptance or grant.
    let absent_target = dir.join("unprovisioned-merge.sqlite");
    for (mode, cfg) in [
        (
            "run",
            json!({
                "binding": binding, "native_db": path, "merge_db": absent_target,
                "artifact_root": dir, "exact_selection": recipe,
            }),
        ),
        (
            "reconcile",
            json!({
                "binding": binding, "native_db": path,
                "attempt": attempt.attempt, "hold_generation": attempt.generation,
                "actor": "fixture-operator", "reason": "sensor-entry-probe",
            }),
        ),
    ] {
        let config = dir.join(format!("{mode}.json"));
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&config)
            .unwrap();
        serde_json::to_writer(file, &cfg).unwrap();
        // The command error is deliberately coarse. Observe access to the
        // private db to rule out a false positive at config or UID validation.
        let events =
            inotify::init(inotify::CreateFlags::NONBLOCK | inotify::CreateFlags::CLOEXEC).unwrap();
        let watch = inotify::add_watch(&events, path, inotify::WatchFlags::ACCESS).unwrap();
        let output = Command::new(binary)
            .args([mode.as_ref(), config.as_os_str()])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{mode} unexpectedly succeeded");
        assert!(output.stdout.is_empty());
        assert_eq!(
            output.stderr,
            b"orders-merge-operator: MERGE_BINDING_REFUSED\n"
        );
        let mut buf = [MaybeUninit::uninit(); 128];
        let mut events = inotify::Reader::new(events, &mut buf);
        let event = events
            .next()
            .expect("sidecar must read the actual v77 database");
        assert_eq!(event.wd(), watch);
        assert!(event.events().contains(inotify::ReadFlags::ACCESS));
    }
    assert!(!absent_target.exists());
    assert!(!roles.receipt_socket.exists());
    let mut reopened = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    assert_eq!(reopened.deployment(), load.deployment);
    assert_eq!(counts(&reopened, id), (1, 1, 1, 1));
    assert_eq!(
        reopened.inspect_held_consumption(id).unwrap(),
        Some(held.clone())
    );
    assert_eq!(
        reopened
            .recover_planned_gated_consumption(id, operation, &scope, writes)
            .unwrap()
            .as_ref(),
        Some(load.recipe)
    );
    assert_eq!(reopened.checkpoint(SOURCE).unwrap().revision, 3);
    assert_eq!(
        reopened.lookup_consumption_reconciliation(id).unwrap(),
        None
    );
    assert_eq!(
        reopened
            .consumed_input(load.intent.scope(), &load.intent.inputs()[0])
            .unwrap(),
        None
    );
    assert_eq!(
        read_invocation(&reopened.conn, id)
            .unwrap()
            .unwrap()
            .invocation,
        retained_root
    );
    let accepted: bool = reopened
        .conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM accepted WHERE (run, revision, task) = (?1, ?2, ?3))",
            [&id.run, &id.revision, &id.task],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!accepted);
    let worker = reopened.register_worker("split-role-entry-probe").unwrap();
    assert_eq!(
        reopened
            .reserve_gated_consumption(id, &worker, 60_000, load.admission, load.intent)
            .unwrap(),
        None
    );
    println!(
        "SENSOR_SPLIT_ROLE_ENTRY format={format} namespace={} incarnation={} run={} revision={} task={} definition={} offered_binding={identity} adapter={ADAPTER} operator_uid={} receipt_uid={} receipt_socket={} operation={operation} scope={scope} write={} recipe={} attempt={} epoch={} generation={} run_and_reconcile=refused_after_db_read hold=unchanged",
        load.deployment.namespace,
        load.deployment.incarnation,
        id.run,
        id.revision,
        id.task,
        root.definition,
        roles.operator_uid,
        roles.receipt_uid,
        roles.receipt_socket.display(),
        resource.as_str(),
        blob_digest(recipe.as_bytes()),
        attempt.attempt,
        attempt.epoch,
        attempt.generation,
    );
}
