//! One independently provisioned registration, debited by the native owner.

use super::{
    MAX_LAUNCH, RetainedImportPins,
    custody::{
        MAX_RECORD, OPEN_READ, Result, Stop, directory, encode, exact, lock, read_private,
        write_once,
    },
    local_cutoff, register_retained,
};
use flow_model::{identity::blob_digest, native_task::valid_key};
use rustix::{
    fs::{self, Mode, OFlags},
    io::{self, Errno},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs::File,
    io as stdio,
    time::{Duration, Instant},
};

const CONFIG: &str = "retained-registration";
const PLAN: &str = "retained-launch-plan";
const PREPARED: &str = "retained-prepared";
const SPENT: &str = "retained-registration-spent";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ServiceRun {
    instance: String,
    cluster: String,
    generation: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    previous: ServiceRun,
    current: ServiceRun,
    cutoff_ns: u64,
    reserved_starts: u8,
    decoder_sha256: String,
    prepared_sha256: String,
    scope: RetainedImportPins,
}

impl Config {
    fn deadline(&self) -> Result<Instant> {
        let old = &self.previous;
        let fresh = &self.current;
        if self.version != 1
            || self.reserved_starts != 1
            || old.instance != fresh.instance
            || old.cluster != fresh.cluster
            || fresh.cluster != self.scope.registration.system_identifier.to_string()
            || old.generation == fresh.generation
            || ![&old.instance, &old.generation, &fresh.generation]
                .into_iter()
                .all(|key| valid_key(key))
            || !flow_model::native_task::valid_digest(&self.decoder_sha256)
        {
            return Err(Stop::Refused);
        }
        let until = local_cutoff(self.cutoff_ns).map_err(|_| Stop::Expired)?;
        if until.saturating_duration_since(Instant::now()) > Duration::from_secs(30) {
            return Err(Stop::Refused);
        }
        Ok(until)
    }

    fn check_epoch(&self, root: &File) -> Result<()> {
        // This entry supports the original and its first confirmed successor.
        let old = encode(&json!(self.previous))?;
        exact(
            root,
            "policy",
            &encode(&json!({"format": 1, "initial": self.previous, "epochs": 2}))?,
            true,
        )?;
        exact(root, "run-0", &old, true)?;
        exact(root, "closed-0", &old, true)?;
        exact(root, "run-1", &encode(&json!(self.current))?, true)?;
        if !matches!(
            fs::statat(root, "closed-1", fs::AtFlags::SYMLINK_NOFOLLOW),
            Err(Errno::NOENT)
        ) {
            return Err(Stop::Refused);
        }
        let manifest: Value =
            serde_json::from_slice(&read_private(root, "plan", MAX_RECORD, true)?)
                .map_err(|_| Stop::Refused)?;
        let deployment = &self.scope.registration.deployment;
        if manifest["format"] != "rustflow-launch-assignments-v1"
            || manifest["epoch_managed"] != true
            || manifest["namespace"] != deployment.namespace
            || manifest["incarnation"] != deployment.incarnation
            || manifest["server_run"] != self.previous.generation
        {
            return Err(Stop::Refused);
        }
        Ok(())
    }
}

pub(crate) fn run() -> std::result::Result<(), ()> {
    register().map_err(|_| ())
}

fn register() -> Result<()> {
    // Reopen the directory through stdin to get our own open-file-description;
    // an inherited flock cannot stand in for acquiring the epoch gate.
    let root = directory(fs::openat(
        stdio::stdin(),
        ".",
        OPEN_READ | OFlags::DIRECTORY,
        Mode::empty(),
    ))?;
    lock(&root)?;
    let config_bytes = read_private(&root, CONFIG, MAX_RECORD, true)?;
    let config: Config = serde_json::from_slice(&config_bytes).map_err(|_| Stop::Refused)?;
    let until = config.deadline()?;
    config.check_epoch(&root)?;

    let plan = read_private(&root, PLAN, MAX_LAUNCH, false)?;
    let prepared = read_private(&root, PREPARED, MAX_RECORD, false)?;
    if blob_digest(&plan) != config.scope.registration.plan_sha256
        || blob_digest(&prepared) != config.prepared_sha256
    {
        return Err(Stop::Refused);
    }
    live(until)?;
    write_once(
        &root,
        SPENT,
        &encode(&json!({
            "version": 1, "server_run": config.current, "reserved_starts": 1,
            "configuration_sha256": blob_digest(&config_bytes),
        }))?,
    )?;
    live(until)?;
    let ack =
        register_retained(&config.scope, &plan, &prepared, until).map_err(|_| Stop::Unconfirmed)?;
    if ack.invocation != config.scope.registration.invocation || !valid_key(&ack.worker) {
        return Err(Stop::Unconfirmed);
    }
    let mut reply = encode(&json!({
        "invocation": ack.invocation, "worker": ack.worker,
        "plan_sha256": config.scope.registration.plan_sha256,
        "predecessors": config.scope.registration.predecessors,
        "decoder_sha256": config.decoder_sha256,
    }))?;
    reply.push(b'\n');
    if reply.len() > 1024 {
        return Err(Stop::Unconfirmed);
    }
    config.check_epoch(&root)?;
    let out = stdio::stdout();
    let flags = fs::fcntl_getfl(&out).map_err(|_| Stop::LocalIo)?;
    fs::fcntl_setfl(&out, flags | OFlags::NONBLOCK).map_err(|_| Stop::LocalIo)?;
    live(until)?;
    if io::write(&out, &reply).map_err(|_| Stop::Unconfirmed)? != reply.len() {
        return Err(Stop::Unconfirmed);
    }
    Ok(())
}

fn live(until: Instant) -> Result<()> {
    if Instant::now() >= until {
        return Err(Stop::Expired);
    }
    Ok(())
}
