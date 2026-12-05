//! Private Linux service-account entry points; not ordinary task authoring.
use crate::private_operator_config::{read_private_config, validate_private_database};
use flow_model::{
    Error,
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, ProtectedConsumptionHistory, ProtectedConsumptionIntent,
        ProtectedConsumptionReconciliation, ReconcileConsumption,
    },
    native_selection::{CaptureSelection, ExactCaptureRequest},
    native_task::{Deployment, InvocationId, Receipt, TaskCommands},
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::NativeMaterialization,
};
use flow_runtime::{
    operator_recovery::unix_inbox::trusted_parents,
    protected_consumption::{
        DestinationLookup, DestinationReconciliation, Dispatch, DispatchResult,
        ProtectedDestination, dispatch_gated, reconcile_held,
    },
};
use flow_store::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[path = "destination.rs"]
mod destination;
#[path = "endpoint.rs"]
mod endpoint;

const CONFIG: Error = Error("MERGE_BINDING_REFUSED");
const UNCONFIRMED: Error = Error("MERGE_UNCONFIRMED_CHECK_HISTORY");
const CONFIG_LIMIT: u64 = 96 * 1024;
const INPUT_LIMIT: u64 = 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BindingConfig {
    version: u8,
    namespace: String,
    incarnation: String,
    run: String,
    revision: String,
    task: String,
    intent: String,
    // This is the bounded 8b4a4ab3 selector. It is not an address or proof.
    destination: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DestinationSelection {
    adapter: String,
    destination_scope: String,
    resource: String,
}

struct Binding {
    deployment: Deployment,
    id: InvocationId,
    intent: ProtectedConsumptionIntent,
    writes: WriteSet,
    identity: String,
}

impl BindingConfig {
    fn bind(self) -> Result<Binding, Error> {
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
        if self.version != 1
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
            destination::ADAPTER,
            &deployment,
            &id,
            &self.intent,
            &selection.resource,
        ))?;
        Ok(Binding {
            deployment,
            id,
            intent,
            writes,
            identity,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatchConfig {
    binding: BindingConfig,
    native_db: PathBuf,
    merge_db: PathBuf,
    receipt_socket: PathBuf,
    artifact_root: PathBuf,
    exact_selection: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptConfig {
    binding: BindingConfig,
    merge_db: PathBuf,
    receipt_socket: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecoveryConfig {
    binding: BindingConfig,
    native_db: PathBuf,
    receipt_socket: PathBuf,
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
        Some("submit" | "run") => run(load(config, uid)?, uid, mode == "submit"),
        Some("serve-receipt") => {
            let cfg: ReceiptConfig = load(config, uid)?;
            let binding = cfg.binding.bind()?;
            private_db(&cfg.merge_db, uid)?;
            let receipt = destination::OriginalReader::open(&cfg.merge_db, &binding)?;
            endpoint::serve(&cfg.receipt_socket, uid, &binding, &receipt)?;
            Ok(json!({"version":1,"status":"served"}))
        }
        Some("reconcile") => recover(load(config, uid)?, uid),
        _ => Err(CONFIG),
    }
}

fn run(cfg: DispatchConfig, uid: u32, submit: bool) -> Result<Value, Error> {
    let binding = cfg.binding.bind()?;
    endpoint::private_endpoint(&cfg.receipt_socket, uid)?;
    let exact = ExactCaptureRequest::parse_retained(&cfg.exact_selection).map_err(|_| CONFIG)?;
    let request = exact.as_request();
    if request.exact_inputs != Some(binding.intent.inputs()) {
        return Err(CONFIG);
    }
    let mut store = native_store(&cfg.native_db, uid, &binding)?;
    if !submit
        && store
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
    let selected = store.plan_capture_inputs(&request).map_err(|_| CONFIG)?;
    let input = binding.selected_input(&selected).ok_or(CONFIG)?;
    private_db(&cfg.merge_db, uid)?;
    let writer = destination::Writer::open(&cfg.merge_db, &binding)?;
    if submit {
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
        receipt: ReceiptPort::new(&binding, &cfg.receipt_socket, uid),
    };
    let worker = store
        .register_worker("private-orders-merge")
        .map_err(|_| CONFIG)?;
    match dispatch_gated(
        &mut store,
        &mut adapter,
        Dispatch {
            id: &binding.id,
            worker: &worker,
            lease_ms: 60_000,
            request: &request,
            operation: binding.intent.operation(),
            writes: &binding.writes,
        },
        |candidate| *candidate == selected,
    ) {
        Ok(DispatchResult::Accepted(receipt)) => Ok(accepted(&receipt)),
        Ok(DispatchResult::NotAdmitted) => Ok(json!({"version":1,"status":"not_admitted"})),
        Ok(DispatchResult::Uncertain) | Err(_) => Err(UNCONFIRMED),
    }
}

fn recover(cfg: RecoveryConfig, uid: u32) -> Result<Value, Error> {
    let binding = cfg.binding.bind()?;
    let attempt = key(&cfg.attempt)?;
    let actor = key(&cfg.actor)?;
    let reason = key(&cfg.reason)?;
    let mut store = native_store(&cfg.native_db, uid, &binding)?;
    store.check_reconciliation_authority().map_err(|_| CONFIG)?;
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
    let mut endpoint = ReceiptPort::new(&binding, &cfg.receipt_socket, uid);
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

struct ReceiptPort<'a> {
    binding: &'a Binding,
    path: &'a Path,
    uid: u32,
    original: Option<ConsumptionConfirmation>,
}

impl<'a> ReceiptPort<'a> {
    fn new(binding: &'a Binding, path: &'a Path, uid: u32) -> Self {
        Self {
            binding,
            path,
            uid,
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
            self.original = endpoint::lookup(self.path, self.uid, self.binding).ok();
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
            let _ambiguous = self.writer.apply(binding, &self.payload);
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
