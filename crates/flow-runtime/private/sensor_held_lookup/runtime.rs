use crate::{
    operator::{BindingConfig, ReceiptPort, endpoint},
    private_operator_config::{read_private_config, validate_private_database},
};
use flow_model::{
    Error,
    identity::blob_digest,
    native_selection::ExactCaptureRequest,
    native_task::{Deployment, Invocation, valid_key},
};
use flow_runtime::{
    operator_recovery::unix_inbox::endpoint_mode, protected_consumption::DestinationLookup,
};
use flow_store::native_task::{SensorHeldPin, SensorPassPin, check_sensor_held_pin};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs,
    io::{Read, Write},
    os::unix::{
        fs::{MetadataExt, PermissionsExt},
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

// The proof runs in the existing private mapped namespace. This UID is the
// deployment owner, not the receipt reader or operator.
const OWNER_UID: u32 = 0;
const CONFIG_LIMIT: u64 = 96 * 1024;
const REFUSED: Error = Error("SENSOR_HELD_AUTHORITY_REFUSED");
const UNKNOWN: Error = Error("SENSOR_HELD_RECEIPT_UNCONFIRMED");
const OWNER_WAIT: Duration = Duration::from_secs(8);

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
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

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Association {
    original: Original,
    adapter: String,
    actor: String,
    operator_uid: u32,
    receipt_uid: u32,
    receipt_socket: PathBuf,
}

impl Association {
    fn receipt_binding(&self) -> Result<crate::operator::Binding, Error> {
        let original = &self.original;
        if !original.invocation.is_valid()
            || !valid_key(&original.attempt)
            || original.epoch != 1
            || original.hold_generation <= 0
            || !valid_key(&self.actor)
        {
            return Err(REFUSED);
        }
        let cfg: BindingConfig = serde_json::from_value(json!({
            "version": 2,
            "namespace": original.deployment.namespace,
            "incarnation": original.deployment.incarnation,
            "run": original.invocation.id.run,
            "revision": original.invocation.id.revision,
            "task": original.invocation.id.task,
            "intent": original.intent,
            "destination": json!({
                "adapter": self.adapter,
                "destination_scope": flow_model::native_consumption::ProtectedConsumptionIntent::parse_retained(
                    &original.intent, &original.deployment.namespace).map_err(|_| REFUSED)?.scope_digest(),
                "resource": original.resource,
            }).to_string(),
            "roles": {
                "operator_uid": self.operator_uid,
                "receipt_uid": self.receipt_uid,
                "receipt_socket": self.receipt_socket,
            },
        }))
        .map_err(|_| REFUSED)?;
        cfg.bind().map_err(|_| REFUSED)
    }

    fn commitment(&self) -> Result<String, Error> {
        // All fields are owner data. This compares the exact offer under the
        // already-authenticated session; a hash alone authenticates nobody.
        let bytes = serde_json::to_vec(&("rustflow/private-sensor-held-association/v1", self))
            .map_err(|_| REFUSED)?;
        Ok(blob_digest(&bytes))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, tag = "status", content = "association")]
enum Record {
    Active(Association),
    Revoked(Association),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnerConfig {
    native_db: PathBuf,
    slot: PathBuf,
    owner_socket: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OperatorConfig {
    owner_socket: PathBuf,
    offer: Association,
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [mode, config] = args else {
        return Err(REFUSED);
    };
    require_mapped_owner()?;
    let uid = rustix::process::geteuid().as_raw();
    let config = Path::new(config);
    match mode.to_str() {
        Some("owner") if uid == OWNER_UID => serve_owner(load(config, uid)?),
        Some("lookup") if uid != OWNER_UID => lookup(load(config, uid)?, uid),
        _ => Err(REFUSED),
    }
}

fn require_mapped_owner() -> Result<(), Error> {
    // This executable is only the explicit non-root mapped-namespace proof.
    // Never treat host root in the initial user namespace as the fixture owner.
    let mut raw = String::new();
    fs::File::open("/proc/self/uid_map")
        .map_err(|_| REFUSED)?
        .take(4097)
        .read_to_string(&mut raw)
        .map_err(|_| REFUSED)?;
    let mut line = raw.lines().next().ok_or(REFUSED)?.split_whitespace();
    if raw.len() > 4096
        || line.next() != Some("0")
        || !line
            .next()
            .and_then(|s| s.parse::<u32>().ok())
            .is_some_and(|uid| uid > 0 && uid < u32::MAX)
        || line.next() != Some("1")
        || line.next().is_some()
    {
        return Err(REFUSED);
    }
    Ok(())
}

fn load<T: serde::de::DeserializeOwned>(path: &Path, uid: u32) -> Result<T, Error> {
    read_private_config(path, uid, CONFIG_LIMIT).map_err(|_| REFUSED)
}

fn serve_owner(cfg: OwnerConfig) -> Result<Value, Error> {
    if endpoint_mode(&cfg.owner_socket, OWNER_UID).ok() != Some(0o660) {
        return Err(REFUSED);
    }
    let listener = UnixListener::bind(&cfg.owner_socket).map_err(|_| REFUSED)?;
    let result = (|| {
        fs::set_permissions(&cfg.owner_socket, fs::Permissions::from_mode(0o660))
            .map_err(|_| REFUSED)?;
        writeln!(std::io::stdout().lock(), "ready").map_err(|_| REFUSED)?;
        let mut fds = [PollFd::new(&listener, PollFlags::IN)];
        let timeout = Timespec {
            tv_sec: 3,
            tv_nsec: 0,
        };
        if poll(&mut fds, Some(&timeout)).ok() != Some(1) {
            return Err(REFUSED);
        }
        let (mut stream, _) = listener.accept().map_err(|_| REFUSED)?;
        let selected = active_record(&cfg.slot)?;
        let binding = selected.receipt_binding()?;
        endpoint::authenticate(&stream, selected.operator_uid).map_err(|_| REFUSED)?;
        let selected_digest = selected.commitment()?;
        let mut offered = [0; 71]; // sha256: + 64 hexadecimal digits
        read_offer(&mut stream, &mut offered)?;
        if offered.as_slice() != selected_digest.as_bytes() {
            return Err(REFUSED);
        }
        verify_native(&cfg.native_db, &selected, &binding)?;
        // The serialized fixture owner keeps the use open until the operator
        // disconnects. This is not a deployed live-revocation protocol.
        endpoint::write(&mut stream, &[1]).map_err(|_| REFUSED)?;
        stream
            .set_read_timeout(Some(OWNER_WAIT))
            .map_err(|_| REFUSED)?;
        if stream.read(&mut [0]).map_err(|_| REFUSED)? != 0 {
            return Err(REFUSED);
        }
        Ok(json!({"version": 1, "status": "owner-checked"}))
    })();
    let _ = fs::remove_file(&cfg.owner_socket);
    result
}

fn active_record(slot: &Path) -> Result<Association, Error> {
    let metadata = fs::symlink_metadata(slot).map_err(|_| REFUSED)?;
    if !metadata.is_dir() || metadata.uid() != OWNER_UID || metadata.mode() & 0o7777 != 0o700 {
        return Err(REFUSED);
    }
    let path = slot.join("association.json");
    if fs::symlink_metadata(&path).map_err(|_| REFUSED)?.mode() & 0o7777 != 0o600 {
        return Err(REFUSED);
    }
    match load(&path, OWNER_UID)? {
        Record::Active(selected) => Ok(selected),
        Record::Revoked(_retained) => Err(REFUSED),
    }
}

fn verify_native(
    path: &Path,
    selected: &Association,
    binding: &crate::operator::Binding,
) -> Result<(), Error> {
    validate_private_database(path, OWNER_UID).map_err(|_| REFUSED)?;
    let original = &selected.original;
    let recipe = ExactCaptureRequest::parse_retained(&original.recipe).map_err(|_| REFUSED)?;
    check_sensor_held_pin(
        path,
        &SensorHeldPin {
            deployment: &original.deployment,
            invocation: &original.invocation,
            recipe: &recipe,
            intent: &binding.intent,
            writes: &binding.writes,
            attempt: &original.attempt,
            epoch: original.epoch,
            hold_generation: original.hold_generation,
            required_pass: original.required_pass.as_ref(),
        },
    )
    .map_err(|_| REFUSED)
}

fn read_offer(stream: &mut UnixStream, mut missing: &mut [u8]) -> Result<(), Error> {
    let deadline = Instant::now() + Duration::from_secs(2);
    while !missing.is_empty() {
        stream
            .set_read_timeout(Some(endpoint::remaining(deadline).map_err(|_| REFUSED)?))
            .map_err(|_| REFUSED)?;
        match stream.read(missing) {
            Ok(0) => return Err(REFUSED),
            Ok(n) => missing = &mut missing[n..],
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => (),
            Err(_) => return Err(REFUSED),
        }
    }
    Ok(())
}

fn lookup(cfg: OperatorConfig, uid: u32) -> Result<Value, Error> {
    if cfg.offer.operator_uid != uid {
        return Err(REFUSED);
    }
    let binding = cfg.offer.receipt_binding()?;
    let offered = cfg.offer.commitment()?;
    let mut owner = endpoint::connect_pinned(&cfg.owner_socket, OWNER_UID).map_err(|_| REFUSED)?;
    owner
        .set_write_timeout(Some(Duration::from_secs(2)))
        .map_err(|_| REFUSED)?;
    owner.write_all(offered.as_bytes()).map_err(|_| REFUSED)?;
    let mut reply = [0; 2];
    if endpoint::frame(&mut owner, &mut reply).map_err(|_| REFUSED)? != [1] {
        return Err(REFUSED);
    }
    let mut receipt = ReceiptPort::new(&binding);
    let result = receipt
        .lookup_original(&binding.intent, &binding.writes)
        .ok_or(UNKNOWN)?;
    receipt.verify_confirmation(&result).map_err(|_| UNKNOWN)?;
    drop(owner);
    let original = cfg.offer.original;
    Ok(json!({
        "version": 1,
        "status": "original-receipt-observed",
        "definition": original.invocation.definition,
        "attempt": original.attempt,
        "hold_generation": original.hold_generation,
        "confirmation": result.canonical_json(),
    }))
}
