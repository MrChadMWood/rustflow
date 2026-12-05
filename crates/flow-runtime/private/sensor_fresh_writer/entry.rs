//! No route from the ordinary sidecar command selector.
use super::*;
use flow_model::{artifact_ref::ArtifactRef, native_task::valid_key, result_bundle::CheckSlot};
use std::io::{Read, Write};
use std::time::Duration;

#[path = "wire.rs"]
mod wire;
use wire::{Hello, LIMIT, OWNER, RECEIPT, Spend, WRITER, live};

const REFUSED: Error = Error("SENSOR_FRESH_WRITER_REFUSED");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Provision {
    binding: BindingConfig,
    invocation: flow_model::native_task::Invocation,
    recipe: String,
    slot: CheckSlot,
    evaluation_commit: String,
    artifact: String,
    worker: String,
    target: PathBuf,
    target_device: u64,
    target_inode: u64,
    owner_socket: PathBuf,
}

pub(crate) fn write(path: &Path) -> Result<(), Error> {
    if rustix::process::geteuid().as_raw() != WRITER {
        return Err(REFUSED);
    }
    // Static provision, never a fence, ACK or payload file. Compare its
    // exact bytes with those independently held by the authenticated owner.
    let raw = crate::private_operator_config::read_private_file(path, WRITER, LIMIT as u64)
        .map_err(|_| REFUSED)?;
    let commitment = blob_digest(&raw);
    let provision: Provision = serde_json::from_slice(&raw).map_err(|_| REFUSED)?;
    let binding = provision.binding.bind()?;
    let recipe = ExactCaptureRequest::parse_retained(&provision.recipe).map_err(|_| REFUSED)?;
    let artifact = ArtifactRef::parse(provision.artifact.as_bytes()).map_err(|_| REFUSED)?;
    if binding.roles.operator_uid != WRITER
        || binding.roles.receipt_uid != RECEIPT
        || binding.id != provision.invocation.id
        || binding.identity == provision.invocation.definition
        || !provision.invocation.is_valid()
        || provision.invocation.inputs != binding.intent.selection_digest()
        || provision.invocation.output_contract != binding.intent.contract_digest()
        || recipe.as_request().exact_inputs != Some(binding.intent.inputs())
        || binding.intent.inputs() != [provision.slot.subject.materialization_id.as_str()]
        || !valid_key(&provision.evaluation_commit)
        || !valid_key(&provision.worker)
        || artifact.local_blob_name().is_none()
    {
        return Err(REFUSED);
    }
    let mut socket = endpoint::connect_pinned(&provision.owner_socket, OWNER)?;
    let peer = rustix::net::sockopt::socket_peercred(&socket).map_err(|_| REFUSED)?;
    if rustix::process::getppid() != Some(peer.pid) {
        return Err(REFUSED);
    }
    let mut nonce = [0; 32];
    fs::File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut nonce))
        .map_err(|_| REFUSED)?;
    let hello = serde_json::to_vec(&Hello {
        provision: commitment.clone(),
        nonce,
    })
    .map_err(|_| REFUSED)?;
    socket
        .set_write_timeout(Some(Duration::from_secs(2)))
        .map_err(|_| REFUSED)?;
    socket
        .write_all(&(hello.len() as u32).to_be_bytes())
        .and_then(|()| socket.write_all(&hello))
        .map_err(|_| REFUSED)?;
    // EOF frames exactly one spend. A second payload on the same stream is
    // not a valid frame. We leave our write half open until transaction exit.
    let mut buf = [0; LIMIT + 1];
    let raw = endpoint::frame(&mut socket, &mut buf)?;
    let spend: Spend = serde_json::from_slice(raw).map_err(|_| REFUSED)?;
    if raw.len() > LIMIT
        || spend.nonce != nonce
        || spend.provision != commitment
        || spend.fence.deployment != binding.deployment
        || spend.fence.invocation != binding.id
        || spend.fence.epoch != 1
        || spend.fence.worker_incarnation != provision.worker
        || !valid_key(&spend.fence.attempt)
        || !live(spend.expires_at_ms)
        || spend.payload.len() as u64 != artifact.byte_count()
        || blob_digest(&spend.payload) != artifact.blob_digest()
    {
        return Err(REFUSED);
    }

    let target_matches = || {
        fs::symlink_metadata(&provision.target).is_ok_and(|m| {
            m.is_file() && m.dev() == provision.target_device && m.ino() == provision.target_inode
        })
    };
    if !live(spend.expires_at_ms) {
        return Err(REFUSED);
    }
    if !target_matches() {
        return Err(CONFIG);
    }
    let mut writer = destination::Writer::open(&provision.target, &binding, None, None)?;
    if !target_matches() {
        return Err(CONFIG);
    }
    if !live(spend.expires_at_ms) {
        return Err(REFUSED);
    }
    writer.apply(&binding, &spend.payload, || live(spend.expires_at_ms))?;
    // Intentional loss: no reply bytes on the authenticated writer session.
    // The child exits only after the production writer transaction returns.
    Ok(())
}

pub(crate) fn serve(path: &Path) -> Result<(), Error> {
    let uid = rustix::process::geteuid().as_raw();
    if uid != RECEIPT {
        return Err(REFUSED);
    }
    serve_receipt(load(path, uid)?, uid)
}

pub(crate) fn observe(path: &Path) -> Result<(), Error> {
    let uid = rustix::process::geteuid().as_raw();
    if uid != WRITER {
        return Err(REFUSED);
    }
    let binding = load::<BindingConfig>(path, uid)?.bind()?;
    let confirmation = endpoint::lookup(&binding)?;
    writeln!(
        std::io::stdout().lock(),
        "{}",
        confirmation.canonical_json()
    )
    .map_err(|_| REFUSED)
}
