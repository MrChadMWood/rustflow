//! Private Linux service-account entry points; not ordinary task authoring.
use crate::private_operator_config::{read_private_config, validate_private_database};
use flow_model::{
    Error,
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, ConsumptionReconciliationHistory, ProtectedConsumptionHistory,
        ProtectedConsumptionIntent, ProtectedConsumptionReconciliation, ReconcileConsumption,
    },
    native_selection::{CaptureSelection, ExactCaptureRequest},
    native_task::{Deployment, InvocationId, Receipt, TaskCommands},
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::NativeMaterialization,
};
use flow_runtime::{
    capture_inbox::dispatch_ordered_sqlite,
    operator_recovery::unix_inbox::trusted_parents,
    protected_consumption::{
        DestinationLookup, DestinationReconciliation, Dispatch, DispatchResult,
        ProtectedDestination, dispatch_gated, reconcile_held,
    },
};
use flow_store::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use rusqlite::{Connection, OpenFlags, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs,
    os::unix::fs::MetadataExt,
    path::{Component, Path, PathBuf},
    time::{Duration, Instant},
};

#[path = "destination.rs"]
mod destination;
#[path = "endpoint.rs"]
pub(crate) mod endpoint;
#[cfg(feature = "sensor-fresh-writer-fixture")]
#[path = "../../private/sensor_fresh_writer/entry.rs"]
#[allow(
    dead_code,
    reason = "the stock example never routes to the fixture entry"
)]
pub(crate) mod fresh_fixture;
#[path = "order.rs"]
mod order;
#[path = "provision.rs"]
mod provision;
#[path = "sensor.rs"]
mod sensor;
#[path = "target_manifest.rs"]
mod target_manifest;

const CONFIG: Error = Error("MERGE_BINDING_REFUSED");
const UNCONFIRMED: Error = Error("MERGE_UNCONFIRMED_CHECK_HISTORY");
const CONFIG_LIMIT: u64 = 96 * 1024;
const INPUT_LIMIT: u64 = 1024 * 1024;

#[derive(Clone, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BindingConfig {
    version: u8,
    namespace: String,
    incarnation: String,
    run: String,
    revision: String,
    task: String,
    intent: String,
    // This is the bounded 8b4a4ab3 selector. It is not an address or proof.
    destination: String,
    roles: Roles,
}

#[derive(Clone, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Roles {
    operator_uid: u32,
    receipt_uid: u32,
    receipt_socket: PathBuf,
}

impl Roles {
    fn validate(&self) -> Result<(), Error> {
        let valid_uid = |uid| uid != 0 && uid != u32::MAX;
        if !valid_uid(self.operator_uid)
            || !valid_uid(self.receipt_uid)
            || self.operator_uid == self.receipt_uid
            || !self.receipt_socket.is_absolute()
            || self.receipt_socket.file_name().is_none()
            || !self
                .receipt_socket
                .components()
                .all(|c| matches!(c, Component::RootDir | Component::Normal(_)))
            || rustix::net::SocketAddrUnix::new(&self.receipt_socket).is_err()
        {
            return Err(CONFIG);
        }
        Ok(())
    }
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct DestinationSelection {
    adapter: String,
    destination_scope: String,
    resource: String,
}

pub(crate) struct Binding {
    deployment: Deployment,
    id: InvocationId,
    pub(crate) intent: ProtectedConsumptionIntent,
    pub(crate) writes: WriteSet,
    identity: String,
    roles: Roles,
}

impl BindingConfig {
    pub(crate) fn bind(self) -> Result<Binding, Error> {
        let namespace = key(&self.namespace)?;
        key(&self.incarnation)?;
        let deployment = Deployment {
            namespace: self.namespace,
            incarnation: self.incarnation,
        };
        let id = InvocationId {
            run: self.run,
            revision: self.revision,
            task: self.task,
        };
        self.roles.validate()?;
        if self.version != 2
            || !id.is_valid()
            || self.destination.len() > 1024
            || !self.destination.trim_start().starts_with('{')
        {
            return Err(CONFIG);
        }
        let selection: DestinationSelection =
            serde_json::from_str(&self.destination).map_err(|_| CONFIG)?;
        let intent =
            ProtectedConsumptionIntent::parse_retained(&self.intent, &deployment.namespace)
                .map_err(|_| CONFIG)?;
        let [input] = intent.inputs() else {
            return Err(CONFIG);
        };
        if selection.adapter != destination::ADAPTER
            || selection.destination_scope != intent.scope_digest()
            || intent.scope().application_digest(input).ok().as_deref() != Some(intent.operation())
        {
            return Err(CONFIG);
        }
        let writes = WriteSet::new(
            namespace,
            &[WriteScope::Resource(key(&selection.resource)?)],
        )
        .map_err(|_| CONFIG)?;
        let identity = digest(&(
            "rustflow/private-orders-merge-binding/v2",
            destination::ADAPTER,
            &deployment,
            &id,
            &self.intent,
            &selection.resource,
            &self.roles,
        ))?;
        Ok(Binding {
            deployment,
            id,
            intent,
            writes,
            identity,
            roles: self.roles,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatchConfig {
    binding: BindingConfig,
    native_db: PathBuf,
    merge_db: PathBuf,
    target_manifest: Option<PathBuf>,
    artifact_root: PathBuf,
    exact_selection: String,
    order: Option<order::Order>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptConfig {
    binding: BindingConfig,
    merge_db: PathBuf,
    target_manifest: Option<PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecoveryConfig {
    binding: BindingConfig,
    native_db: PathBuf,
    attempt: String,
    hold_generation: i64,
    actor: String,
    reason: String,
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [mode, config] = args else {
        return Err(CONFIG);
    };
    let uid = rustix::process::geteuid().as_raw();
    let config = Path::new(config);
    match mode.to_str() {
        Some("provision-pair") if uid == 0 => provision::pair(load(config, uid)?),
        Some("resolve-pair") if uid == 0 => provision::resolve(load(config, uid)?),
        Some("sensor-wake") => sensor::wake(load(config, uid)?, uid),
        Some("sensor-resolve") => sensor::resolve(load(config, uid)?, uid),
        Some(mode @ ("bind-order" | "submit" | "run")) => run(load(config, uid)?, uid, mode, false),
        Some("serve-receipt") => {
            let cfg: ReceiptConfig = load(config, uid)?;
            serve_receipt(cfg, uid)?;
            Ok(json!({"version":1,"status":"served"}))
        }
        Some("reconcile") => recover(load(config, uid)?, uid),
        _ => Err(CONFIG),
    }
}

fn serve_receipt(cfg: ReceiptConfig, uid: u32) -> Result<(), Error> {
    let binding = cfg.binding.bind()?;
    if uid != binding.roles.receipt_uid {
        return Err(CONFIG);
    }
    let association = association(cfg.target_manifest.as_deref(), &binding)?;
    let receipt = destination::OriginalReader::open(&cfg.merge_db, &binding, association.as_ref())?;
    endpoint::serve(&binding, &receipt)
}

fn run(cfg: DispatchConfig, uid: u32, mode: &str, sensor_launch: bool) -> Result<Value, Error> {
    let binding = cfg.binding.bind()?;
    if uid != binding.roles.operator_uid {
        return Err(CONFIG);
    }
    let exact = ExactCaptureRequest::parse_retained(&cfg.exact_selection).map_err(|_| CONFIG)?;
    let request = exact.as_request();
    if request.exact_inputs != Some(binding.intent.inputs()) {
        return Err(CONFIG);
    }
    let mut store = native_store(&cfg.native_db, uid, &binding)?;
    let selected = store.plan_capture_inputs(&request).map_err(|_| CONFIG)?;
    let input = binding.selected_input(&selected).ok_or(CONFIG)?;
    let association = association(cfg.target_manifest.as_deref(), &binding)?;
    if mode == "run"
        && !sensor_launch
        && association.as_ref().is_some_and(|pair| {
            pair.predecessor(&binding).is_some()
                && pair
                    .sensor()
                    .is_some_and(|sensor| sensor.daily_predecessor.is_some())
        })
    {
        return Err(CONFIG);
    }
    if association
        .as_ref()
        .and_then(|pair| pair.sensor())
        .is_some_and(|sensor| {
            cfg.native_db != sensor.native_db || cfg.artifact_root != sensor.artifact_root
        })
    {
        return Err(CONFIG);
    }
    if let Some(order) = &cfg.order {
        let pair = association.as_ref().ok_or(CONFIG)?;
        order.check_pair(&store, &binding, pair, &exact, &selected)?;
        if mode == "bind-order" || mode == "submit" {
            destination::OriginalReader::open(&cfg.merge_db, &binding, Some(pair))?;
            if mode == "bind-order" {
                if pair.predecessor(&binding).is_some() {
                    return Err(CONFIG);
                }
                if let Some(pass) = pair
                    .sensor()
                    .and_then(|sensor| sensor.required_pass.as_ref())
                {
                    store.bind_ordered_capture_scope_with_pass(
                        &binding.deployment,
                        binding.intent.scope(),
                        request.source,
                        request.policy,
                        order.first(),
                        pass,
                    )
                } else {
                    store.bind_ordered_capture_scope(
                        &binding.deployment,
                        binding.intent.scope(),
                        request.source,
                        request.policy,
                        order.first(),
                    )
                }
                .map_err(|_| CONFIG)?;
                return Ok(json!({"version":1,"status":"bound"}));
            }
            if pair.sensor().is_some() {
                return Err(CONFIG);
            }
            store
                .submit_ordered_gated_consumption(
                    binding.id.clone(),
                    binding.identity.clone(),
                    binding.intent.scope(),
                    &exact,
                    order.boundary(),
                    &binding.writes,
                )
                .map_err(|_| CONFIG)?;
            return Ok(json!({"version":1,"status":"submitted"}));
        }
        if !store
            .matches_ordered_gated_consumption(
                &binding.deployment,
                &binding.id,
                &binding.identity,
                binding.intent.scope(),
                &exact,
                order.boundary(),
                order.first(),
                &binding.writes,
            )
            .map_err(|_| CONFIG)?
        {
            return Err(CONFIG);
        }
    } else if mode == "bind-order" {
        return Err(CONFIG);
    } else if mode == "run" {
        check_native_binding(&cfg.native_db, &binding)?;
        if store
            .recover_planned_gated_consumption(
                &binding.id,
                binding.intent.operation(),
                &binding.intent.scope_digest(),
                &binding.writes,
            )
            .map_err(|_| CONFIG)?
            .as_ref()
            != Some(&exact)
        {
            return Err(CONFIG);
        }
    }
    let prior = match association
        .as_ref()
        .and_then(|pair| pair.predecessor(&binding).map(|original| (pair, original)))
    {
        Some((pair, original)) => {
            let Some(prior) = confirmed_predecessor(&store, &cfg.native_db, original, pair)? else {
                return Ok(json!({"version":1,"status":"not_admitted"}));
            };
            Some(prior)
        }
        None => None,
    };
    let writer = destination::Writer::open(&cfg.merge_db, &binding, association.as_ref(), prior)?;
    writer.check_order(cfg.order.is_some())?;
    if mode == "submit" {
        store
            .submit_planned_gated_consumption(
                binding.id.clone(),
                binding.identity.clone(),
                &[],
                &request,
                binding.intent.operation(),
                &binding.writes,
            )
            .map_err(|_| CONFIG)?;
        return Ok(json!({"version":1,"status":"submitted"}));
    }
    private_artifacts(&cfg.artifact_root, uid)?;
    let artifacts = LocalArtifacts::open(&cfg.artifact_root, &binding.deployment.namespace)
        .map_err(|_| CONFIG)?;
    let payload = artifacts
        .read_verified(
            &input.artifact,
            INPUT_LIMIT,
            Instant::now() + Duration::from_secs(5),
        )
        .map_err(|_| CONFIG)?;
    let mut adapter = Merge {
        writer,
        payload,
        receipt: ReceiptPort::new(&binding),
    };
    let worker = store
        .register_worker("private-orders-merge")
        .map_err(|_| CONFIG)?;
    let dispatch = Dispatch {
        id: &binding.id,
        worker: &worker,
        lease_ms: 60_000,
        request: &request,
        operation: binding.intent.operation(),
        writes: &binding.writes,
    };
    let available = |candidate: &CaptureSelection| *candidate == selected;
    let result = if cfg.order.is_some() {
        dispatch_ordered_sqlite(&mut store, &mut adapter, dispatch, available)
    } else {
        dispatch_gated(&mut store, &mut adapter, dispatch, available)
    };
    match result {
        Ok(DispatchResult::Accepted(receipt)) => Ok(accepted(&receipt)),
        Ok(DispatchResult::NotAdmitted) => Ok(json!({"version":1,"status":"not_admitted"})),
        Ok(DispatchResult::Uncertain) | Err(_) => Err(UNCONFIRMED),
    }
}

fn association(
    path: Option<&Path>,
    binding: &Binding,
) -> Result<Option<target_manifest::Association>, Error> {
    path.map(|path| target_manifest::Association::load(path, binding))
        .transpose()
}

// A target receipt or a planning snapshot alone cannot unlock a successor.
// The same canonical bytes must appear in native evidence and in the target
// transaction, which still requires a fresh native reservation and grant.
fn confirmed_predecessor(
    store: &SqliteTaskStore,
    native_db: &Path,
    original: &Binding,
    pair: &target_manifest::Association,
) -> Result<Option<destination::PriorReceipt>, Error> {
    let audit = store
        .lookup_consumption_reconciliation(&original.id)
        .map_err(|_| CONFIG)?;
    let confirmation = if let Some(record) = audit {
        if record.authority != original.deployment
            || record.original.intent != original.intent
            || record.original.hold.writes != original.writes
            || record.original.hold.summary.invocation != original.id
        {
            return Err(CONFIG);
        }
        record.confirmation
    } else if pair.is_provisioned() {
        let [input] = original.intent.inputs() else {
            return Err(CONFIG);
        };
        let Some((receipt, confirmation)) = store
            .read_consumed_input_confirmation(original.intent.scope(), input)
            .map_err(|_| CONFIG)?
        else {
            return Ok(None);
        };
        let fence = &receipt.completion.fence;
        if fence.invocation != original.id
            || fence.deployment != original.deployment
            || receipt.completion.outcome != confirmation.outcome_digest()
        {
            return Err(CONFIG);
        }
        confirmation
    } else {
        return Ok(None);
    };
    check_native_binding(native_db, original)?;
    if !original.intent.matches_confirmation(&confirmation) || confirmation.changed_rows() > 1 {
        return Err(CONFIG);
    }
    let confirmation = confirmation.canonical_json();
    // The sensor's receipt commits historical evidence. Its exact native
    // bytes still have to match the destination receipt under the write lock.
    // Successor admission does not depend on access to the historical bytes.
    if pair.sensor().is_none() {
        destination::parse_confirmation(original, &confirmation, None).map_err(|_| CONFIG)?;
    }
    Ok(Some(destination::PriorReceipt {
        operation: original.intent.operation().into(),
        confirmation,
    }))
}

fn recover(cfg: RecoveryConfig, uid: u32) -> Result<Value, Error> {
    let binding = cfg.binding.bind()?;
    if uid != binding.roles.operator_uid {
        return Err(CONFIG);
    }
    let attempt = key(&cfg.attempt)?;
    let actor = key(&cfg.actor)?;
    let reason = key(&cfg.reason)?;
    let mut store = native_store(&cfg.native_db, uid, &binding)?;
    store.check_reconciliation_authority().map_err(|_| CONFIG)?;
    check_native_binding(&cfg.native_db, &binding)?;
    let held = store
        .inspect_held_consumption(&binding.id)
        .map_err(|_| UNCONFIRMED)?
        .filter(|held| {
            held.hold.summary.invocation == binding.id
                && held.hold.summary.attempt == attempt.as_str()
                && held.hold.summary.generation == cfg.hold_generation
                && held.hold.writes == binding.writes
                && held.intent == binding.intent
        })
        .ok_or(CONFIG)?;
    let mut endpoint = ReceiptPort::new(&binding);
    let confirmation = endpoint
        .lookup_original(&held.intent, &held.hold.writes)
        .ok_or(UNCONFIRMED)?;
    let commit = digest(&(
        "rustflow/private-orders-merge-reconciliation/v1",
        &binding.identity,
        &cfg.attempt,
        cfg.hold_generation,
        actor.as_str(),
        reason.as_str(),
    ))?;
    let request = ReconcileConsumption {
        authority: binding.deployment.clone(),
        held,
        confirmation,
        commit: key(&commit)?,
        actor,
        reason,
    };
    let accepted = reconcile_held(&mut store, &mut endpoint, &request, |r| r == &request)
        .map_err(|_| UNCONFIRMED)?;
    Ok(self::accepted(&accepted.receipt))
}

impl Binding {
    fn selected_input<'a>(
        &self,
        selection: &'a CaptureSelection,
    ) -> Option<&'a NativeMaterialization> {
        let [batch] = selection.batches() else {
            return None;
        };
        let [input] = batch.batch.materializations.as_slice() else {
            return None;
        };
        (ProtectedConsumptionIntent::for_selection(selection, self.intent.operation()).ok()?
            == self.intent)
            .then_some(input)
    }
}

pub(crate) struct ReceiptPort<'a> {
    binding: &'a Binding,
    original: Option<ConsumptionConfirmation>,
}

impl<'a> ReceiptPort<'a> {
    pub(crate) fn new(binding: &'a Binding) -> Self {
        Self {
            binding,
            original: None,
        }
    }
}

impl DestinationLookup for ReceiptPort<'_> {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.original = None;
        if intent == &self.binding.intent && writes == &self.binding.writes {
            self.original = endpoint::lookup(self.binding).ok();
        }
        self.original.clone()
    }

    fn verify_confirmation(&mut self, confirmation: &ConsumptionConfirmation) -> Result<(), Error> {
        (self.original.as_ref() == Some(confirmation))
            .then_some(())
            .ok_or(UNCONFIRMED)
    }
}

impl DestinationReconciliation for ReceiptPort<'_> {
    fn verify_final_outcome(&mut self, request: &ReconcileConsumption) -> Result<(), Error> {
        if request.authority != self.binding.deployment
            || request.held.hold.summary.invocation != self.binding.id
            || request.held.intent != self.binding.intent
            || request.held.hold.writes != self.binding.writes
        {
            return Err(UNCONFIRMED);
        }
        // Receipt insertion is terminal in the only approved synchronous
        // writer. No queued requests or later writes are possible for this
        // operation once the original receipt exists.
        self.verify_confirmation(&request.confirmation)
    }
}

struct Merge<'a> {
    writer: destination::Writer,
    payload: Vec<u8>,
    receipt: ReceiptPort<'a>,
}

impl DestinationLookup for Merge<'_> {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.receipt.lookup_original(intent, writes)
    }

    fn verify_confirmation(&mut self, confirmation: &ConsumptionConfirmation) -> Result<(), Error> {
        self.receipt.verify_confirmation(confirmation)
    }
}

impl ProtectedDestination for Merge<'_> {
    fn apply_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        let binding = self.receipt.binding;
        if intent == &binding.intent && writes == &binding.writes {
            binding.selected_input(selection)?;
            let _ambiguous = self.writer.apply(binding, &self.payload, || true);
        }
        // Never use the writer's reply as evidence. The native runner
        // consults only the independently opened original-receipt endpoint.
        None
    }
}

fn accepted(receipt: &Receipt) -> Value {
    json!({"version":1,"status":"accepted","commit":receipt.completion.commit})
}

fn load<T: serde::de::DeserializeOwned>(path: &Path, uid: u32) -> Result<T, Error> {
    read_private_config(path, uid, CONFIG_LIMIT).map_err(|_| CONFIG)
}

fn native_store(path: &Path, uid: u32, binding: &Binding) -> Result<SqliteTaskStore, Error> {
    private_db(path, uid)?;
    let store = SqliteTaskStore::open(path).map_err(|_| CONFIG)?;
    if store.deployment() != &binding.deployment {
        return Err(CONFIG);
    }
    Ok(store)
}

// The native format's immutable invocation definition was set at submission.
// Pin the role and address through restart without re-submitting or reopening
// the input selection. This sidecar check is not reconciliation authority.
fn check_native_binding(path: &Path, binding: &Binding) -> Result<(), Error> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(|_| CONFIG)?;
    conn.busy_timeout(Duration::from_secs(1))
        .map_err(|_| CONFIG)?;
    let matches: bool = conn
        .query_row(
            "SELECT EXISTS (
                SELECT 1 FROM invocation WHERE (run, revision, task, definition)
                    = (?1, ?2, ?3, ?4)
            )",
            params![
                binding.id.run,
                binding.id.revision,
                binding.id.task,
                binding.identity
            ],
            |row| row.get(0),
        )
        .map_err(|_| CONFIG)?;
    if !matches {
        return Err(CONFIG);
    }
    Ok(())
}

fn private_db(path: &Path, uid: u32) -> Result<(), Error> {
    validate_private_database(path, uid).map_err(|_| CONFIG)
}

fn private_artifacts(path: &Path, uid: u32) -> Result<(), Error> {
    trusted_parents(path, uid).map_err(|_| CONFIG)?;
    let m = fs::symlink_metadata(path).map_err(|_| CONFIG)?;
    if !m.is_dir() || m.uid() != uid || m.mode() & 0o077 != 0 {
        return Err(CONFIG);
    }
    Ok(())
}

fn digest(value: &impl serde::Serialize) -> Result<String, Error> {
    Ok(blob_digest(&serde_json::to_vec(value).map_err(|_| CONFIG)?))
}

fn key(value: &str) -> Result<StableKey, Error> {
    StableKey::new(value).map_err(|_| CONFIG)
}
