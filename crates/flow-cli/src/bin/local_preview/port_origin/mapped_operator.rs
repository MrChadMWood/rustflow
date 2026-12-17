//! Installed operator entry: one original operation selected by a logical name.
use super::{LOADER, Snapshot, prepare};
use crate::private_operator_config::{
    read_private_config, read_private_file, validate_private_database,
};
use flow_model::workflow::partitions::ports::PortCut;
use flow_model::{
    Error,
    identity::{BlobHasher, blob_digest},
    native_task::{Deployment, TaskCommands, valid_digest},
    profile,
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{ProposedOutcome, ReturnValue},
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::native_task::{
    SqliteTaskStore,
    local_preview::NAMESPACE,
    mapped_admission::{MappedState, OwnerMappedInput},
};
use flow_store::{MappedConditionQuery, MappedHistoryCut};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

const REFUSED: Error = Error("MAPPED_OPERATOR_REFERENCE_REFUSED");
const NATIVE: Error = Error("MAPPED_OPERATOR_NATIVE_UNCONFIRMED");
const LOADER_REFUSED: Error = Error("MAPPED_NATIVE_LOADER_REFUSED");
const PROFILE: &[u8] =
    include_bytes!("../../../../../../profiles/candidates/builder-linux-dx008.json");
pub(crate) const PREPARED_WORKSPACE_PROFILE: &[u8] =
    include_bytes!("../../../../../../profiles/candidates/prepared-python-linux-dx008.json");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reference {
    version: u8,
    name: String,
    owner_uid: u32,
    native_db: PathBuf,
    incarnation: String,
    operation: String,
    resource: String,
    workspace: PathBuf,
    reviewed: PathBuf,
    reviewed_digest: String,
    source: PathBuf,
    python: PathBuf,
    loader_digest: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MonthlyExplanation {
    version: u8,
    workspace: PathBuf,
    workspace_id: String,
    workflow_id: String,
    task: String,
    window: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MonthlyInputBinding {
    version: u8,
    workspace: PathBuf,
    workspace_id: String,
    workflow_id: String,
    task: String,
    window: String,
    definition_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MonthlyPartitionRegistration {
    version: u8,
    workspace: PathBuf,
    workspace_id: String,
    incarnation: String,
    intent: String,
    record: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ConditionExplanation {
    version: u8,
    workspace: PathBuf,
    workspace_id: String,
    incarnation: String,
    workflow_id: String,
    task: String,
    input: String,
    asset_binding: String,
    materialization: Option<String>,
    at: String,
    since: String,
}

impl ConditionExplanation {
    pub(crate) fn open<'a>(
        &self,
        uid: u32,
        profile: &'a profile::OperationalProfile,
    ) -> Result<Snapshot<'a>, Error> {
        if self.version != 2 {
            return Err(REFUSED);
        }
        private_directory(&self.workspace, uid)?;
        Snapshot::open(&self.workspace, profile)
    }

    pub(crate) fn query(&self) -> Result<MappedConditionQuery<'_>, Error> {
        let sequence = |value: &str| {
            value
                .parse::<u64>()
                .ok()
                .filter(|n| n.to_string() == value)
                .ok_or(REFUSED)
        };
        Ok(MappedConditionQuery {
            at: MappedHistoryCut {
                cut: PortCut {
                    namespace: &self.workspace_id,
                    sequence: sequence(&self.at)?,
                },
                incarnation: &self.incarnation,
            },
            since: sequence(&self.since)?,
            workflow: &self.workflow_id,
            task: &self.task,
            input: &self.input,
            asset_binding: &self.asset_binding,
            materialization: self.materialization.as_deref(),
        })
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Explanation {
    Monthly(MonthlyExplanation),
    Condition(ConditionExplanation),
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let uid = rustix::process::getuid().as_raw();
    if uid != rustix::process::geteuid().as_raw() {
        return Err(REFUSED);
    }
    if let [verb, operands @ ..] = args {
        if verb == "bind-monthly" {
            return bind_monthly(operands, uid);
        }
        if verb == "run-monthly" {
            return run_monthly(operands, uid);
        }
        if verb == "register-monthly-partition" {
            return register_monthly_partition(operands, uid);
        }
    }
    if let [verb, profile] = args
        && verb == "bind-all"
    {
        return crate::runner::ordinary_all::bind(Path::new(profile), uid);
    }
    if let [verb, operands @ ..] = args
        && let Some(
            verb @ ("bind-window" | "run-window" | "inspect-window" | "init-partitions"
            | "register-partition"),
        ) = verb.to_str()
    {
        return super::ordinary_window::execute(verb, operands, uid);
    }
    let [verb, name] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let action = match verb.to_str() {
        Some("project") => true,
        Some("inspect") => false,
        Some("explain") => return explain(Path::new(name), uid),
        _ => return Err(Error("INVALID_ARGUMENTS")),
    };
    let name = name.to_str().ok_or(REFUSED)?;
    if !crate::named_operator::valid_retained_name(name) {
        return Err(REFUSED);
    }
    let image = std::env::current_exe().map_err(|_| REFUSED)?;
    if !image.ends_with("flow_sdk/_bin/flow-local") {
        return Err(REFUSED);
    }
    let root = image.parent().ok_or(REFUSED)?.join(".mapped");
    private_directory(&root, uid)?;
    let reference: Reference =
        read_private_config(&root.join("reference.json"), uid, 16 * 1024).map_err(|_| REFUSED)?;
    if reference.version != 1 || reference.name != name || reference.owner_uid != uid {
        return Err(REFUSED);
    }
    let deployment = Deployment {
        namespace: NAMESPACE.into(),
        incarnation: StableKey::new(&reference.incarnation)?.as_str().into(),
    };
    let operation = StableKey::new(&reference.operation)?;
    validate_private_database(&reference.native_db, uid).map_err(|_| REFUSED)?;
    private_directory(reference.native_db.parent().ok_or(REFUSED)?, uid)?;
    if fs::symlink_metadata(&reference.native_db)
        .map_err(|_| REFUSED)?
        .nlink()
        != 1
    {
        return Err(REFUSED);
    }
    let read = SqliteTaskStore::open_read_only(&reference.native_db).map_err(|_| NATIVE)?;
    if read.deployment() != &deployment {
        return Err(REFUSED);
    }
    if !action {
        let state = read
            .inspect_owner_mapped(&deployment, &operation)
            .map_err(|_| NATIVE)?;
        return report(&read, name, &operation, state);
    }
    drop(read);

    if reference.loader_digest != blob_digest(LOADER.as_bytes()) {
        return Err(LOADER_REFUSED);
    }
    let profile = profile::parse(PROFILE, true)?;
    let reviewed = read_private_file(&reference.reviewed, uid, profile.limits.bytes as u64)
        .map_err(|_| REFUSED)?;
    if reference.reviewed_digest != blob_digest(&reviewed) {
        return Err(REFUSED);
    }
    let reviewed = flow_model::json::parse(&reviewed, profile.limits)?;
    let source = read_private_file(&reference.source, uid, profile.limits.bytes as u64)
        .map_err(|_| REFUSED)?;
    let source = std::str::from_utf8(&source).map_err(|_| REFUSED)?;
    private_directory(&reference.workspace, uid)?;
    interpreter(
        &reference.python,
        uid,
        super::text(&reviewed["observation"]["image"])?,
    )?;
    let writes = WriteSet::new(
        StableKey::new(NAMESPACE)?,
        &[WriteScope::Resource(StableKey::new(&reference.resource)?)],
    )?;
    let checked = prepare(
        &profile,
        &Snapshot::open(&reference.workspace, &profile)?,
        &reviewed,
        source,
        &reference.python,
        &writes,
        None,
    )?;
    // No handoff bytes or digest come from the request. This digest is the
    // output of the loader verification above, rooted in the independent
    // owner reference and exact workspace readback.
    let checked_digest = blob_digest(&checked.admission_input);
    let binding = OwnerMappedInput::new(
        &deployment,
        &operation,
        writes,
        &checked_digest,
        &checked.admission_input,
    )
    .map_err(|_| NATIVE)?;
    let mut store = SqliteTaskStore::open(&reference.native_db).map_err(|_| NATIVE)?;
    let id = binding.admit(&mut store).map_err(|_| NATIVE)?;
    let mut state = binding
        .project(&mut store, &checked.selected)
        .map_err(|_| NATIVE)?;
    if state == MappedState::Dispatched {
        store.recover_expired(&id).map_err(|_| NATIVE)?;
        state = binding.inspect(&store).map_err(|_| NATIVE)?;
    }
    report(&store, name, &operation, Some(state))
}

fn explain(path: &Path, uid: u32) -> Result<Value, Error> {
    let request: Explanation = read_private_config(path, uid, 4096).map_err(|_| REFUSED)?;
    let profile = profile::parse(PREPARED_WORKSPACE_PROFILE, true)?;
    match request {
        Explanation::Monthly(request) if request.version == 1 => {
            private_directory(&request.workspace, uid)?;
            Snapshot::open(&request.workspace, &profile)?.explain_monthly_input_window(
                &request.workspace_id,
                &request.workflow_id,
                &request.task,
                &request.window,
            )
        }
        Explanation::Condition(request) => request
            .open(uid, &profile)?
            .explain_mapped_condition(request.query()?),
        _ => Err(REFUSED),
    }
}

fn bind_monthly(args: &[OsString], uid: u32) -> Result<Value, Error> {
    let (path, expected_pin) = match args {
        [path] => (path, None),
        [path, pin] => (
            path,
            Some(pin.to_str().filter(|s| valid_digest(s)).ok_or(REFUSED)?),
        ),
        _ => return Err(Error("INVALID_ARGUMENTS")),
    };
    let request: MonthlyInputBinding =
        read_private_config(Path::new(path), uid, 4096).map_err(|_| REFUSED)?;
    if request.version != 1 {
        return Err(REFUSED);
    }
    private_directory(&request.workspace, uid)?;
    let profile = profile::parse(PREPARED_WORKSPACE_PROFILE, true)?;
    Snapshot::open(&request.workspace, &profile)?.bind_monthly_input_window(
        &request.workspace_id,
        &request.workflow_id,
        &request.task,
        &request.window,
        &request.definition_id,
        expected_pin,
    )
}

fn register_monthly_partition(args: &[OsString], uid: u32) -> Result<Value, Error> {
    use flow_model::{asset, identity::is_event_id};
    const INVALID: Error = Error("INVALID_MONTHLY_PARTITION_REGISTRATION");
    const WORKSPACE: Error = Error("MONTHLY_PARTITION_WORKSPACE_MISMATCH");
    const PIN: Error = Error("MONTHLY_PARTITION_RECORD_MISMATCH");

    let [path, expected_record] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let profile = profile::parse(PREPARED_WORKSPACE_PROFILE, true)?;
    let raw = read_private_file(Path::new(path), uid, profile.limits.bytes as u64)?;
    let request: MonthlyPartitionRegistration =
        serde_json::from_value(flow_model::json::parse(&raw, profile.limits)?)
            .map_err(|_| INVALID)?;
    if request.version != 1
        || !is_event_id("workspace", &request.workspace_id)
        || !is_event_id("incarnation", &request.incarnation)
        || !is_event_id("command", &request.intent)
    {
        return Err(INVALID);
    }
    let payload = asset::parse_record(&request.record, profile.limits)?;
    if !matches!(
        payload.domain(),
        "partition_space" | "partition_time_axis" | "partition_mapping"
    ) {
        return Err(INVALID);
    }
    let record_id = request.record["record_id"].as_str().ok_or(INVALID)?;
    if expected_record.to_str() != Some(record_id) {
        return Err(PIN);
    }

    private_directory(&request.workspace, uid)?;
    let summary = Snapshot::open(&request.workspace, &profile)?.summary()?;
    if summary["workspace_id"] != request.workspace_id
        || summary["incarnation"] != request.incarnation
        || summary.get("restoration").is_some()
    {
        return Err(WORKSPACE);
    }

    let mut store = flow_store::Store::open(&request.workspace, &profile)?;
    let stamp = store.stamp();
    if stamp.incarnation != request.incarnation {
        return Err(WORKSPACE);
    }
    let receipt = store.register_asset_record(&stamp, &request.intent, &request.record)?;
    Ok(json!({"record_id": record_id, "receipt": receipt}))
}

fn run_monthly(args: &[OsString], uid: u32) -> Result<Value, Error> {
    use crate::runner::monthly_materialization;
    let [path, binding_pin] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let pin = binding_pin
        .to_str()
        .filter(|s| valid_digest(s))
        .ok_or(REFUSED)?;
    let request: MonthlyInputBinding = read_private_config(Path::new(path), uid, 4096)?;
    if request.version != 1 {
        return Err(REFUSED);
    }
    private_directory(&request.workspace, uid)?;
    let db = request.workspace.join("monthly-native.sqlite");
    let profile = profile::parse(PREPARED_WORKSPACE_PROFILE, true)?;
    let replay = |store: &SqliteTaskStore| {
        store
            .replay_monthly_materialization(
                &request.workspace_id,
                &request.workflow_id,
                &request.task,
                &request.window,
                &request.definition_id,
                pin,
                profile.limits,
            )
            .map_err(|_| Error("MONTHLY_MATERIALIZATION_BINDING_MISMATCH"))
    };
    let report = |(receipt, bundle, coordinate): (
        flow_model::native_task::Receipt,
        flow_model::result_bundle::ResultBundle,
        flow_model::release::AssetCoordinate,
    )| {
        let result: Value = serde_json::from_slice(bundle.canonical_bytes()).map_err(|_| NATIVE)?;
        Ok(
            json!({"version": 1, "state": "accepted", "binding_pin": pin,
            "coordinate": coordinate, "codec": {"id": "json", "version": "1"},
            "receipt": receipt, "bundle": result}),
        )
    };
    let existing = match fs::symlink_metadata(&db) {
        Ok(metadata) if metadata.nlink() == 1 => {
            validate_private_database(&db, uid)?;
            let store = SqliteTaskStore::open_read_only(&db).map_err(|_| NATIVE)?;
            if let Some(receipt) = replay(&store)? {
                return report(receipt);
            }
            true
        }
        Ok(_) => return Err(REFUSED),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => return Err(REFUSED),
    };
    let staged = Snapshot::open(&request.workspace, &profile)?.stage_monthly_materialization(
        &request.workspace_id,
        &request.workflow_id,
        &request.task,
        &request.window,
        &request.definition_id,
        pin,
    )?;
    let implementation = staged.implementation();
    let field = |key| implementation[key].as_str().ok_or(LOADER_REFUSED);
    let cwd = Path::new(field("cwd")?);
    private_directory(cwd, uid)?;
    let (python, sdk) = flow_runtime::sdk_bundle::SdkPackage::shipped_for_fixed_probe(
        &profile,
        Path::new(field("interpreter")?),
    )?;
    let image = interpreter(&python, uid, field("interpreter_digest")?)?;
    let result = monthly_materialization::run(
        &request.workspace,
        &db,
        existing,
        &staged,
        &profile,
        &python,
        &image,
        cwd,
        &sdk,
    );
    if let Ok(store) = SqliteTaskStore::open_read_only(&db)
        && let Some(receipt) = replay(&store)?
    {
        return report(receipt);
    }
    result?;
    Err(NATIVE)
}

fn private_directory(path: &Path, uid: u32) -> Result<(), Error> {
    trusted_parents(path, uid).map_err(|_| REFUSED)?;
    let meta = fs::symlink_metadata(path).map_err(|_| REFUSED)?;
    if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(REFUSED);
    }
    Ok(())
}

fn interpreter(path: &Path, uid: u32, expected: &str) -> Result<File, Error> {
    const LIMIT: u64 = 128 * 1024 * 1024;
    trusted_parents(path, uid).map_err(|_| LOADER_REFUSED)?;
    let flags = (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits();
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(flags as i32)
        .open(path)
        .map_err(|_| LOADER_REFUSED)?;
    let metadata = file.metadata().map_err(|_| LOADER_REFUSED)?;
    if !valid_digest(expected)
        || !metadata.is_file()
        || ![0, uid].contains(&metadata.uid())
        || metadata.mode() & 0o022 != 0
        || metadata.len() > LIMIT
    {
        return Err(LOADER_REFUSED);
    }
    // Check the trusted executable before invoking it. The isolated probe
    // independently rechecks the running image and ABI.
    let mut reader = BufReader::new((&file).take(LIMIT + 1));
    let mut hasher = BlobHasher::default();
    loop {
        let bytes = reader.fill_buf().map_err(|_| LOADER_REFUSED)?;
        if bytes.is_empty() {
            let (actual, size) = hasher.finish();
            return if size <= LIMIT && actual == expected {
                Ok(file)
            } else {
                Err(LOADER_REFUSED)
            };
        }
        let count = bytes.len();
        hasher.update(bytes)?;
        reader.consume(count);
    }
}

fn report(
    store: &SqliteTaskStore,
    name: &str,
    operation: &StableKey,
    state: Option<MappedState>,
) -> Result<Value, Error> {
    let evidence = match state {
        None => json!({"state": "not_admitted"}),
        Some(MappedState::Ready) => json!({"state": "ready"}),
        Some(MappedState::Dispatched) => json!({"state": "dispatched"}),
        Some(MappedState::Held {
            attempt,
            generation,
        }) => {
            json!({"state": "held", "attempt": attempt, "generation": generation})
        }
        Some(MappedState::Accepted(receipt)) => {
            let bundle = store
                .lookup_bundle(&receipt.completion.commit)
                .map_err(|_| NATIVE)?
                .ok_or(NATIVE)?;
            let ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Integer(value)),
                ..
            } = bundle.proposal()
            else {
                return Err(NATIVE);
            };
            json!({"state": "accepted", "receipt": receipt, "value": value})
        }
    };
    Ok(json!({"version": 1, "name": name, "operation": operation.as_str(), "evidence": evidence}))
}
