//! The owner retains the test-only native handle. The writer and receipt
//! subprocesses are separate mapped roles and cannot open the native store.
use super::*;
use crate::native_task::{
    active_deadline, now,
    sensor_held_reader::{SensorHeldPin, SensorPassPin, check_sensor_held_pin},
};
use flow_model::{
    native_consumption::{
        ConsumptionConfirmation, ConsumptionReconciliationRecord, DestinationEvidence,
        GatedConsumptionCommands, ProtectedConsumptionCommands, ProtectedConsumptionIntent,
    },
    native_task::{Admission, Cancellation, ReadyPage, Recovery},
    protected_admission::ProtectedAdmission,
};
use protected_consumption::{
    DestinationLookup, Dispatch, DispatchResult, ProtectedDestination, dispatch_gated,
};
use role_association::{accept, bind, endpoint_dir};
use rustix::{
    net::sockopt::socket_peercred,
    process::{Gid, Uid},
};
use serde_json::{Value, json};
use std::{
    cell::Cell,
    io::{BufRead, BufReader, Read, Write},
    net::Shutdown,
    os::unix::{
        fs::{MetadataExt, PermissionsExt},
        net::UnixStream,
        process::CommandExt,
    },
    process::Stdio,
};

#[path = "../../../../../../../../flow-runtime/private/sensor_fresh_writer/wire.rs"]
mod wire;
use wire::{Hello, LIMIT, OWNER, RECEIPT, Spend, WRITER, live};
// Compile the actual dispatcher source in the only build that owns a
// writable v77 handle. No copy of its logic or reverse crate dependency.
#[path = "../../../../../../../../flow-runtime/src/protected_consumption.rs"]
#[allow(
    dead_code,
    reason = "this fixture exercises gated dispatch and reconciliation"
)]
mod protected_consumption;
mod reconcile;

const GROUP: u32 = 1;
const ADAPTER: &str = "rustflow/private-orders-merge/v1";
const EXAMPLE: &str = "/sensor-fresh-writer";
const LEASE: u32 = 60_000;
const RACE_LEASE: u32 = 8_000;

// This transient ACK is only created by the decorator's fresh native
// authorize call. It never comes from a hold, retained gate, or wire input.
struct Acknowledged {
    fence: Fence,
    expires_at_ms: i64,
}

struct OwnerCommands<'a> {
    store: &'a mut SqliteTaskStore,
    root: &'a Invocation,
    load: Load<'a>,
    worker: &'a str,
    lease_ms: u32,
    reserved: Option<Fence>,
    acknowledged: &'a Cell<Option<Acknowledged>>,
}

impl GatedConsumptionCommands for OwnerCommands<'_> {
    fn reserve_gated_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<Fence>> {
        if id != &self.root.id
            || worker != self.worker
            || lease_ms != self.lease_ms
            || admission != self.load.admission
            || intent != self.load.intent
            || self.reserved.is_some()
        {
            return Err(Rejection::Conflict.into());
        }
        let fence = GatedConsumptionCommands::reserve_gated_consumption(
            self.store, id, worker, lease_ms, admission, intent,
        )?;
        self.reserved.clone_from(&fence);
        Ok(fence)
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool> {
        if self.reserved.take().as_ref() != Some(fence)
            || fence.epoch != 1
            || &fence.deployment != self.load.deployment
        {
            return Err(Rejection::Stale.into());
        }
        if !GatedConsumptionCommands::authorize_gated_dispatch(self.store, fence)? {
            return Ok(false);
        }
        // No competing authority writer exists in this fixture, and the
        // supervisor waits synchronously for the writer before cancellation.
        // Read only the exact native lease of the just-acknowledged fence:
        // this check is necessary for time, not a source of authorization.
        let lease = active_deadline(
            &self.store.conn,
            self.load.deployment,
            fence,
            now(&self.store.conn)?,
        )?;
        if !live(lease.expires_at_ms) {
            return Err(Rejection::Stale.into());
        }
        self.acknowledged.set(Some(Acknowledged {
            fence: fence.clone(),
            expires_at_ms: lease.expires_at_ms,
        }));
        Ok(true)
    }
}

impl ProtectedConsumptionCommands for OwnerCommands<'_> {
    fn plan_protected_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<CaptureSelection> {
        if ExactCaptureRequest::from_request(request).ok().as_ref() != Some(self.load.recipe) {
            return Err(Rejection::Conflict.into());
        }
        self.store.plan_protected_inputs(request)
    }

    fn claim_consumption(
        &mut self,
        _: &InvocationId,
        _: &str,
        _: u32,
        _: &ProtectedAdmission,
        _: &ProtectedConsumptionIntent,
    ) -> Result<Option<Admission>> {
        unreachable!("fixture has no ordinary claim")
    }

    fn confirm_consumption(
        &mut self,
        _: &Completion,
        _: &CaptureSelectionRequest<'_>,
        _: &DestinationEvidence<'_>,
        _: impl FnOnce(&ConsumptionConfirmation) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<Receipt> {
        unreachable!("this fixture returns no inline confirmation")
    }
}

impl TaskCommands for OwnerCommands<'_> {
    type Error = CommandError;

    fn deployment(&self) -> &Deployment {
        self.store.deployment()
    }
    fn register_worker(&mut self, _: &str) -> Result<String> {
        unreachable!()
    }
    fn submit(&mut self, _: &Invocation) -> Result<()> {
        unreachable!()
    }
    fn ready(&self, _: Option<&InvocationId>, _: u32) -> Result<ReadyPage> {
        unreachable!()
    }
    fn expired(&self, _: u32) -> Result<Vec<InvocationId>> {
        unreachable!()
    }
    fn claim(&mut self, _: &InvocationId, _: &str, _: u32) -> Result<Option<Admission>> {
        unreachable!()
    }
    fn renew(&mut self, _: &Fence, _: u32) -> Result<i64> {
        unreachable!()
    }
    fn recover_expired(&mut self, _: &InvocationId) -> Result<Recovery> {
        unreachable!()
    }
    fn cancel(&mut self, _: &InvocationId) -> Result<Cancellation> {
        unreachable!()
    }
    fn complete(&mut self, _: &Completion) -> Result<Receipt> {
        unreachable!()
    }
    fn lookup(&self, _: &str) -> Result<Option<Receipt>> {
        unreachable!()
    }
}

struct Session<'a> {
    stream: Option<(UnixStream, Hello)>,
    acknowledged: &'a Cell<Option<Acknowledged>>,
    load: Load<'a>,
    selected: &'a CaptureSelection,
    payload: Vec<u8>,
    spent: Option<Fence>,
    saw_eof: bool,
}

impl ProtectedDestination for Session<'_> {
    fn apply_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        let Acknowledged {
            fence,
            expires_at_ms,
        } = self.acknowledged.take()?;
        let (mut stream, hello) = self.stream.take()?;
        if intent != self.load.intent
            || selection != self.selected
            || writes != self.load.admission.writes()
            || !live(expires_at_ms)
        {
            return None;
        }
        self.spent = Some(fence.clone());
        let raw = serde_json::to_vec(&Spend {
            nonce: hello.nonce,
            provision: hello.provision,
            fence,
            expires_at_ms,
            payload: std::mem::take(&mut self.payload),
        })
        .unwrap();
        assert!(raw.len() <= LIMIT);
        stream.write_all(&raw).ok()?;
        stream.shutdown(Shutdown::Write).ok()?;
        self.saw_eof = stream.read(&mut [0]).ok() == Some(0);
        None
    }
}

impl DestinationLookup for Session<'_> {
    fn lookup_original(
        &mut self,
        _: &ProtectedConsumptionIntent,
        _: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        // Deliberately no receipt capability during dispatch, whether the
        // handoff was refused or its reply was lost. No inline native accept.
        None
    }

    fn verify_confirmation(
        &mut self,
        _: &ConsumptionConfirmation,
    ) -> std::result::Result<(), flow_model::Error> {
        unreachable!("receipt-only observation is a separate invocation")
    }
}

fn child(uid: u32, mode: &str, config: &Path) -> Command {
    let mut child = Command::new(EXAMPLE);
    child.uid(uid).gid(GROUP).arg(mode).arg(config);
    child
}

fn assign(path: &Path, uid: u32, mode: u32) {
    rustix::fs::chown(path, Some(Uid::from_raw(uid)), Some(Gid::from_raw(GROUP))).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

fn write_config(path: &Path, data: &Value, uid: u32) -> String {
    let raw = serde_json::to_vec(data).unwrap();
    assert!(raw.len() <= LIMIT);
    fs::write(path, &raw).unwrap();
    assign(path, uid, 0o600);
    blob_digest(&raw)
}

fn hello(stream: &mut UnixStream, writer_pid: u32, provision: &str) -> Option<Hello> {
    let peer = socket_peercred(&*stream).ok()?;
    if peer.uid.as_raw() != WRITER || peer.pid.as_raw_pid() as u32 != writer_pid {
        return None;
    }
    let mut size = [0; 4];
    stream.read_exact(&mut size).ok()?;
    let n = u32::from_be_bytes(size) as usize;
    if n > LIMIT {
        return None;
    }
    let mut raw = vec![0; n];
    stream.read_exact(&mut raw).ok()?;
    let hello: Hello = serde_json::from_slice(&raw).ok()?;
    (hello.provision == provision).then_some(hello)
}

fn refuse_expired(
    config: &Path,
    listener: &std::os::unix::net::UnixListener,
    commitment: &str,
    root: &Invocation,
    deployment: &Deployment,
    worker: &str,
    payload: &[u8],
) {
    let writer = child(WRITER, "writer", config)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stream = accept(listener);
    let hello = hello(&mut stream, writer.id(), commitment).unwrap();
    // Test only a known-invalid wire frame. There is deliberately no native
    // reserve, ACK or live attempt behind this expired fence.
    let expired = Spend {
        nonce: hello.nonce,
        provision: hello.provision,
        fence: Fence {
            invocation: root.id.clone(),
            deployment: deployment.clone(),
            worker_incarnation: worker.into(),
            epoch: 1,
            attempt: "expired-fixture".into(),
        },
        expires_at_ms: 0,
        payload: payload.to_vec(),
    };
    stream
        .write_all(&serde_json::to_vec(&expired).unwrap())
        .unwrap();
    stream.shutdown(Shutdown::Write).unwrap();
    let result = writer.wait_with_output().unwrap();
    assert!(!result.status.success(), "{result:?}");
    assert_eq!(
        String::from_utf8(result.stderr).unwrap().trim_end(),
        "sensor-fresh-writer: SENSOR_FRESH_WRITER_REFUSED",
    );
}

fn counts_at(target: &Path) -> (i64, i64, Vec<u8>) {
    rusqlite::Connection::open_with_flags(target, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .unwrap()
        .query_row(
            "SELECT n, (SELECT count(*) FROM receipts), (SELECT body FROM orders WHERE id = 1)
             FROM apply_probe",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
}

struct ReceiptPeer<'a> {
    config: &'a Path,
    observer: &'a Path,
    socket: &'a Path,
    namespace: &'a str,
}

impl ReceiptPeer<'_> {
    fn read(&self) -> Option<ConsumptionConfirmation> {
        let mut peer = child(RECEIPT, "serve-receipt", self.config)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        BufReader::new(peer.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        if ready.trim_end() != "ready" {
            let _ = peer.kill();
            let _ = peer.wait();
            return None;
        }
        // `observe` is lookup-only. The existing destination protocol pins
        // this client's transport UID (WRITER), not the native audit actor.
        let result = child(WRITER, "observe", self.observer).output().unwrap();
        let status = peer.wait().unwrap();
        if !status.success() || !result.status.success() || self.socket.exists() {
            return None;
        }
        let raw = std::str::from_utf8(&result.stdout).ok()?.trim_end();
        let confirmation = ConsumptionConfirmation::parse_retained(raw, self.namespace).ok()?;
        (confirmation.canonical_json() == raw).then_some(confirmation)
    }
}

pub(in crate::native_task::trigger) fn check(
    path: &Path,
    root: &Invocation,
    key: &str,
    load: Load<'_>,
    cas: &LocalArtifacts,
    target_baseline: &[u8],
) -> Option<ConsumptionReconciliationRecord> {
    let reconcile = std::env::var_os("RUSTFLOW_TEST_SENSOR_RECONCILE").is_some();
    let lease_ms = if reconcile { RACE_LEASE } else { LEASE };
    let mut store = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    // Exact replay rechecks the committed request, catalog root, selection,
    // full declared writes and the immutable original PASS attachment.
    assert_eq!(
        load.admit_with_check(&mut store, key, Some(exact_version::PASS))
            .unwrap(),
        root.id
    );
    let selected = store
        .plan_protected_inputs(&load.recipe.as_request())
        .unwrap();
    let materialization = &selected.batches()[0].batch.materializations[0];
    // Dispatch the bytes verified from the exact selected CAS reference, not
    // the known fixture bytes that provision an equal existing target row.
    let payload = cas
        .read_verified(
            &materialization.artifact,
            target_baseline.len() as u64,
            deadline(),
        )
        .unwrap();
    assert_eq!(payload, target_baseline);
    let slot = load.required_check.unwrap();
    let worker = store.register_worker("checked-destination-worker").unwrap();
    let scratch = Scratch::new("fresh-writer");
    assign(scratch.path(), OWNER, 0o755);
    let target_dir = scratch.path().join("d");
    fs::create_dir(&target_dir).unwrap();
    assign(&target_dir, WRITER, 0o2750);
    let target = target_dir.join("orders");
    let owner_socket = scratch.path().join("o/s");
    let receipt_socket = scratch.path().join("r/s");
    endpoint_dir(&owner_socket, OWNER);
    endpoint_dir(&receipt_socket, RECEIPT);
    let listener = bind(&owner_socket);
    let [WriteScope::Resource(resource)] = load.admission.writes().scopes() else {
        panic!("expected the original complete singleton write set")
    };
    let roles = json!({
        "operator_uid": WRITER, "receipt_uid": RECEIPT, "receipt_socket": receipt_socket,
    });
    // Preserve the exact v2 binding field order used by Roles serialization.
    let identity = blob_digest(
        &serde_json::to_vec(&(
            "rustflow/private-orders-merge-binding/v2",
            ADAPTER,
            load.deployment,
            &root.id,
            load.intent.canonical_json(),
            resource.as_str(),
            MergeRoles {
                operator_uid: WRITER,
                receipt_uid: RECEIPT,
                receipt_socket: &receipt_socket,
            },
        ))
        .unwrap(),
    );
    assert_ne!(identity, root.definition);
    let binding = json!({
        "version": 2, "namespace": load.deployment.namespace, "incarnation": load.deployment.incarnation,
        "run": root.id.run, "revision": root.id.revision, "task": root.id.task,
        "intent": load.intent.canonical_json(),
        "destination": json!({
            "adapter": ADAPTER, "destination_scope": load.intent.scope_digest(), "resource": resource.as_str(),
        }).to_string(),
        "roles": roles,
    });
    {
        let conn = rusqlite::Connection::open(&target).unwrap();
        // Existing local_merge_binding target and apply probe; no writer
        // schema change. The probe counts attempted DML even for a zero-row merge.
        conn.execute_batch(
            "CREATE TABLE merge_binding (singleton INTEGER PRIMARY KEY CHECK(singleton = 1), identity TEXT NOT NULL) STRICT;
             CREATE TABLE orders (id INTEGER PRIMARY KEY, body BLOB NOT NULL) STRICT;
             CREATE TABLE receipts (operation TEXT PRIMARY KEY, confirmation TEXT NOT NULL) STRICT;
             CREATE TABLE apply_probe (n INTEGER NOT NULL);
             INSERT INTO apply_probe VALUES (0);
             CREATE TRIGGER observe_attempt BEFORE INSERT ON orders
             BEGIN UPDATE apply_probe SET n = n + 1; END;",
        ).unwrap();
        conn.execute("INSERT INTO merge_binding VALUES (1, ?1)", [&identity])
            .unwrap();
        conn.execute("INSERT INTO orders VALUES (1, ?1)", [target_baseline])
            .unwrap();
        conn.execute("UPDATE apply_probe SET n = 0", []).unwrap();
    }
    assign(&target, WRITER, 0o640);
    let target_pin = fs::metadata(&target).unwrap();
    let config = scratch.path().join("writer");
    let mut provision = json!({
        "binding": binding, "invocation": root, "recipe": load.recipe.canonical_json(),
        "slot": slot, "evaluation_commit": exact_version::PASS,
        "artifact": String::from_utf8(materialization.artifact.canonical_bytes().unwrap()).unwrap(),
        "worker": worker, "target": target, "target_device": target_pin.dev(),
        "target_inode": target_pin.ino(), "owner_socket": owner_socket,
    });
    let commitment = write_config(&config, &provision, WRITER);
    assert_eq!(counts_at(&target), (0, 0, target_baseline.to_vec()));

    // A substituted but applicable PASS pin is not the owner's provision.
    // This authenticated writer gets no grant, no payload, and no target call.
    provision["evaluation_commit"] = json!(exact_version::OTHER_PASS);
    write_config(&config, &provision, WRITER);
    let mut rejected = child(WRITER, "writer", &config).spawn().unwrap();
    let mut crossed = accept(&listener);
    assert!(hello(&mut crossed, rejected.id(), &commitment).is_none());
    drop(crossed);
    assert!(!rejected.wait().unwrap().success());
    assert_eq!(counts(&store, &root.id), (1, 1, 1, 0));
    assert_eq!(counts_at(&target), (0, 0, target_baseline.to_vec()));
    assert!(!receipt_socket.exists());

    provision["evaluation_commit"] = json!(exact_version::PASS);
    assert_eq!(write_config(&config, &provision, WRITER), commitment);
    refuse_expired(
        &config,
        &listener,
        &commitment,
        root,
        load.deployment,
        &worker,
        &payload,
    );
    assert_eq!(counts_at(&target), (0, 0, target_baseline.to_vec()));
    assert!(!receipt_socket.exists());
    let mut writer = child(WRITER, "writer", &config).spawn().unwrap();
    let mut stream = accept(&listener);
    let writer_hello =
        hello(&mut stream, writer.id(), &commitment).expect("authenticated original provision");
    drop(listener); // This dispatch can spend on this one connection only.
    let acknowledged = Cell::new(None);
    let mut session = Session {
        stream: Some((stream, writer_hello)),
        acknowledged: &acknowledged,
        load,
        selected: &selected,
        payload,
        spent: None,
        saw_eof: false,
    };
    let mut commands = OwnerCommands {
        store: &mut store,
        root,
        load,
        worker: &worker,
        lease_ms,
        reserved: None,
        acknowledged: &acknowledged,
    };
    assert_eq!(
        dispatch_gated(
            &mut commands,
            &mut session,
            Dispatch {
                id: &root.id,
                worker: &worker,
                lease_ms,
                request: &load.recipe.as_request(),
                operation: load.intent.operation(),
                writes: load.admission.writes(),
            },
            |found| found == &selected
        )
        .unwrap(),
        DispatchResult::Uncertain
    );
    assert!(
        writer.wait().unwrap().success(),
        "writer exited only after commit"
    );
    assert!(session.saw_eof && session.stream.is_none() && acknowledged.take().is_none());
    let fence = session.spent.unwrap();
    assert_eq!(counts_at(&target), (1, 1, target_baseline.to_vec()));
    assert_eq!(counts(&store, &root.id), (1, 1, 1, 1));
    assert!(!GatedConsumptionCommands::authorize_gated_dispatch(&mut store, &fence).unwrap());
    let terminal = if reconcile {
        fs::remove_file(&owner_socket).unwrap();
        fs::remove_file(&config).unwrap();
        let terminal = reconcile::TerminalTarget::seal(&target, &target_pin);
        // A real expired lease gives the race an initially non-cancelled
        // hold. No DB edits, old hold, scratch reuse or simulated clock.
        reconcile::await_held(&mut store, &root.id);
        Some(terminal)
    } else {
        assert_eq!(
            store.cancel(&root.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        None
    };
    drop(store);
    let reader = SqliteTaskStore::open_sensor_fixture(path, true).unwrap();
    let held = reader.inspect_held_consumption(&root.id).unwrap().unwrap();
    assert_eq!(held.hold.summary.attempt, fence.attempt);
    assert_eq!(held.hold.summary.epoch, fence.epoch);
    let pass = SensorPassPin {
        slot: slot.clone(),
        evaluation_commit: exact_version::PASS.into(),
    };
    let pin = SensorHeldPin {
        deployment: &fence.deployment,
        invocation: root,
        recipe: load.recipe,
        intent: load.intent,
        writes: load.admission.writes(),
        attempt: &fence.attempt,
        epoch: fence.epoch,
        hold_generation: held.hold.summary.generation,
        required_pass: Some(&pass),
    };
    check_sensor_held_pin(path, &pin).unwrap();

    let receipt_cfg = scratch.path().join("receipt");
    write_config(
        &receipt_cfg,
        &json!({"binding": binding, "merge_db": target}),
        RECEIPT,
    );
    let observation_cfg = scratch.path().join("observer");
    write_config(&observation_cfg, &binding, WRITER);
    let receipt_peer = ReceiptPeer {
        config: &receipt_cfg,
        observer: &observation_cfg,
        socket: &receipt_socket,
        namespace: &fence.deployment.namespace,
    };
    let confirmation = receipt_peer
        .read()
        .expect("genuine original destination confirmation");
    assert!(load.intent.matches_confirmation(&confirmation));
    assert_eq!(confirmation.applied(), load.intent.inputs());
    assert_eq!(confirmation.changed_rows(), 0);
    assert_eq!(counts_at(&target), (1, 1, target_baseline.to_vec()));
    assert_eq!(
        reader.inspect_held_consumption(&root.id).unwrap(),
        Some(held)
    );
    assert_eq!(
        reader.lookup_consumption_reconciliation(&root.id).unwrap(),
        None
    );
    assert_eq!(
        reader
            .consumed_input(load.intent.scope(), &load.intent.inputs()[0])
            .unwrap(),
        None
    );
    println!(
        "SENSOR_FRESH_ZERO_ROW run={} definition={} operation={} attempt={} epoch={} receipt={} applies=1 receipts=1 changed_rows=0 lost_reply=true independent_receipt_uid={RECEIPT} hold=unchanged",
        root.id.run,
        root.definition,
        load.intent.operation(),
        fence.attempt,
        fence.epoch,
        confirmation.receipt_digest(),
    );
    drop(reader);
    terminal.as_ref().map(|terminal| {
        reconcile::check(
            path,
            &pin,
            &fence,
            terminal,
            &receipt_peer,
            &scratch.path().join("a/s"),
            confirmation,
        )
    })
}

#[derive(Serialize)]
struct MergeRoles<'a> {
    operator_uid: u32,
    receipt_uid: u32,
    receipt_socket: &'a Path,
}
