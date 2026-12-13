//! Deployment-owner publication of one exact, fresh ordered target.
use super::{
    Binding, BindingConfig, CONFIG, CONFIG_LIMIT, DestinationSelection, INPUT_LIMIT, Roles,
    destination, digest, private_artifacts, private_db, target_manifest,
};
use crate::private_operator_config::read_private_file;
use flow_core::capture_order::{
    AcceptancePolicy, AuthorizedOrder, Decision, InitialBoundary, Requirement, UnsatisfiedAction,
};
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    native_consumption::{
        ConsumptionScope, ProtectedConsumptionIntent, ProtectedConsumptionReconciliation,
    },
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{Deployment, InvocationId, TaskCommands},
};
use flow_runtime::operator_recovery::unix_inbox::{endpoint_mode, trusted_parents};
use flow_store::native_task::{
    DailyPredecessorPolicy, OrderedCapturePass, SqliteTaskStore, ordered_sensor_run_id,
};
use rustix::fs::{CWD, Gid, Mode, RenameFlags, Uid, fchmod, fchown, renameat_with};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Write},
    num::NonZeroU64,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

const REPORT: &str = "owner-report.json";
const REPORT_LIMIT: u64 = 2 * CONFIG_LIMIT;
const TARGET: &str = "target/orders.sqlite";
const MANIFEST: &str = "owner-pair.json";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    version: u8,
    authority_dir: PathBuf,
    native_db: PathBuf,
    artifact_root: PathBuf,
    namespace: String,
    incarnation: String,
    group: u32,
    roles: Roles,
    resource: String,
    selection: Selection,
    operations: [Operation; 2],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sensor_trigger: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    initial_declaration_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    daily_predecessor: Option<DailyPredecessorPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    required_pass: Option<OrderedCapturePass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    required_correction_pass: Option<OrderedCapturePass>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    consumer: String,
    target: String,
    target_incarnation: String,
    generation: NonZeroU64,
    policy: String,
    source: String,
    cut: i64,
    limit: u32,
    readers: BTreeMap<String, String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Operation {
    invocation: InvocationId,
    revision: i64,
    commit: String,
    materialization: String,
}

impl Operation {
    fn boundary(&self) -> InitialBoundary<'_> {
        InitialBoundary {
            revision: self.revision,
            commit: &self.commit,
        }
    }

    fn pin(&self) -> Value {
        json!({"revision": self.revision, "commit": self.commit})
    }
}

impl Selection {
    fn exact(&self, input: &str) -> Result<ExactCaptureRequest, Error> {
        let inputs = [input.to_owned()];
        ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            consumer: &self.consumer,
            target: &self.target,
            target_incarnation: &self.target_incarnation,
            generation: self.generation,
            policy: &self.policy,
            source: &self.source,
            cut: self.cut,
            after: 0,
            limit: self.limit,
            readers: &self.readers,
            exact_inputs: Some(&inputs),
        })
        .map_err(|_| CONFIG)
    }
}

impl Config {
    fn scope(&self) -> Result<ConsumptionScope, Error> {
        let sel = &self.selection;
        ConsumptionScope::new(
            &self.namespace,
            &sel.consumer,
            &sel.target,
            &sel.target_incarnation,
            sel.generation,
        )
        .map_err(|_| CONFIG)
    }

    fn published_path(&self, scope: &ConsumptionScope) -> Result<PathBuf, Error> {
        // Within the fixed owner directory, a scope has one publication name.
        let digest = scope.digest();
        let path = self.authority_dir.join(format!(
            "pair-{}",
            digest.strip_prefix("sha256:").ok_or(CONFIG)?
        ));
        trusted_parents(&path, 0).map_err(|_| CONFIG)?;
        if fs::symlink_metadata(&self.authority_dir)
            .map_err(|_| CONFIG)?
            .mode()
            & 0o022
            != 0
        {
            return Err(CONFIG);
        }
        Ok(path)
    }
}

pub(super) fn resolve(cfg: Config) -> Result<Value, Error> {
    let published = cfg.published_path(&cfg.scope()?)?;
    let pair = target_manifest::Association::read(&published.join(MANIFEST))?;
    let report = read_private_file(&published.join(REPORT), 0, REPORT_LIMIT).map_err(|_| CONFIG)?;
    pair.check_publication(&digest(&cfg)?, &report)?;
    destination::OriginalReader::open(&published.join(TARGET), pair.original(), Some(&pair))?;
    serde_json::from_slice(&report).map_err(|_| CONFIG)
}

pub(super) fn pair(cfg: Config) -> Result<Value, Error> {
    cfg.roles.validate()?;
    if cfg.version != 1 || cfg.group == 0 || cfg.group == u32::MAX {
        return Err(CONFIG);
    }
    if cfg
        .initial_declaration_digest
        .as_ref()
        .is_some_and(|digest| {
            cfg.sensor_trigger.is_none() || !flow_model::native_task::valid_digest(digest)
        })
    {
        return Err(CONFIG);
    }
    let scope = cfg.scope()?;
    let published = cfg.published_path(&scope)?;
    if !matches!(fs::symlink_metadata(&published), Err(e) if e.kind() == ErrorKind::NotFound) {
        return Err(CONFIG);
    }
    let owner = cfg.roles.operator_uid;
    private_db(&cfg.native_db, owner)?;
    private_artifacts(&cfg.artifact_root, owner)?;
    let socket = &cfg.roles.receipt_socket;
    if endpoint_mode(socket, cfg.roles.receipt_uid).ok() != Some(0o660)
        || fs::symlink_metadata(socket.parent().ok_or(CONFIG)?)
            .map_err(|_| CONFIG)?
            .gid()
            != cfg.group
    {
        return Err(CONFIG);
    }

    let [first, next] = &cfg.operations;
    if let Some(pass) = &cfg.required_pass
        && (!pass.is_valid()
            || cfg.sensor_trigger.is_none()
            || cfg.daily_predecessor.is_some()
            || !cfg.operations.iter().any(|op| {
                op.commit == pass.slot.subject_commit
                    && op.materialization == pass.slot.subject.materialization_id
            }))
    {
        return Err(CONFIG);
    }
    if let Some(correction) = &cfg.required_correction_pass
        && (!correction.is_valid()
            || correction.slot.subject_commit != next.commit
            || correction.slot.subject.materialization_id != next.materialization
            || !cfg.required_pass.as_ref().is_some_and(|original| {
                original.slot.subject_commit == first.commit
                    && original.evaluation_commit != correction.evaluation_commit
            }))
    {
        return Err(CONFIG);
    }
    if next.revision != cfg.selection.cut {
        return Err(CONFIG);
    }
    let store = SqliteTaskStore::open_read_only(&cfg.native_db).map_err(|_| CONFIG)?;
    let deployment = store.deployment();
    if deployment.namespace != cfg.namespace || deployment.incarnation != cfg.incarnation {
        return Err(CONFIG);
    }
    store.check_reconciliation_authority().map_err(|_| CONFIG)?;
    if let Some(policy) = &cfg.daily_predecessor {
        if cfg.sensor_trigger.is_none() {
            return Err(CONFIG);
        }
        store
            .check_daily_predecessor_policy(policy)
            .map_err(|_| CONFIG)?;
    }
    let sel = &cfg.selection;
    let order = AuthorizedOrder {
        namespace: &deployment.namespace,
        scope: &scope,
        source: &sel.source,
        cut: sel.cut,
        policy: &sel.policy,
        initial: Some(first.boundary()),
        acceptance: AcceptancePolicy::StrictPerBatch,
        on_unsatisfied: UnsatisfiedAction::WaitForRepair,
    };
    let history = store.read_capture_order(&order).map_err(|_| CONFIG)?;
    let plan = |op: &Operation, predecessor: Option<&str>| {
        let mut invocation = op.invocation.clone();
        if let Some(trigger) = cfg.sensor_trigger.as_deref() {
            if !invocation.run.is_empty() {
                return Err(CONFIG);
            }
            invocation.run =
                ordered_sensor_run_id(&deployment.namespace, trigger, &scope, &op.materialization)
                    .ok_or(CONFIG)?;
        }
        if store
            .read_catalog_invocation(&invocation)
            .map_err(|_| CONFIG)?
            .is_some()
            || store
                .consumed_input(&scope, &op.materialization)
                .map_err(|_| CONFIG)?
                .is_some()
        {
            return Err(CONFIG);
        }
        let exact = sel.exact(&op.materialization)?;
        let planned = history.plan(&order, &exact).map_err(|_| CONFIG)?;
        let [unit] = planned.units.as_slice() else {
            return Err(CONFIG);
        };
        let [batch] = unit.apply_in_order.as_slice() else {
            return Err(CONFIG);
        };
        let [input] = batch.materializations.as_slice() else {
            return Err(CONFIG);
        };
        if batch.commit != op.commit
            || batch.capture.revision() != Some(op.revision)
            || input.artifact.byte_count() > INPUT_LIMIT
            || input.artifact
                != ArtifactRef::local(
                    &deployment.namespace,
                    input.artifact.blob_digest(),
                    input.artifact.byte_count(),
                )
                .map_err(|_| CONFIG)?
        {
            return Err(CONFIG);
        }
        if [
            cfg.required_pass.as_ref(),
            cfg.required_correction_pass.as_ref(),
        ]
        .into_iter()
        .flatten()
        .any(|pass| {
            pass.slot.subject_commit == batch.commit && pass.slot.subject != input.check_subject()
        }) {
            return Err(CONFIG);
        }
        match (&unit.requirement, unit.decision, predecessor) {
            (Requirement::DeclaredSourceOrigin(pin), Decision::PredecessorSatisfied, None)
                if *pin == first.boundary() => {}
            (Requirement::PriorBatch { batch, .. }, Decision::Wait, Some(commit))
                if batch.commit == commit => {}
            _ => return Err(CONFIG),
        }
        let operation = scope
            .application_digest(&op.materialization)
            .map_err(|_| CONFIG)?;
        let intent = unit.bind_operation(&operation).map_err(|_| CONFIG)?;
        let config = binding_config(&cfg, deployment, &invocation, &intent)?;
        let binding = config.clone().bind()?;
        Ok((exact, config, binding))
    };
    let (first_exact, first_config, original) = plan(first, None)?;
    let (next_exact, next_config, successor) = plan(next, Some(&first.commit))?;
    target_manifest::validate_pair(&original, &successor)?;
    drop(store);
    let merge_db = published.join(TARGET);
    let manifest = published.join(MANIFEST);
    let dispatch = |binding: &BindingConfig, exact: &ExactCaptureRequest, order: Value| {
        json!({
            "binding": binding, "native_db": cfg.native_db, "artifact_root": cfg.artifact_root,
            "merge_db": merge_db, "target_manifest": manifest,
            "exact_selection": exact.canonical_json(), "order": order,
        })
    };
    let dispatches = [
        dispatch(&first_config, &first_exact, json!({"first": first.pin()})),
        dispatch(
            &next_config,
            &next_exact,
            json!({"first": next.pin(), "prior": first.pin()}),
        ),
    ];
    let report = json!({"version": 1, "status": "provisioned", "dispatch": dispatches});
    let encoded = serde_json::to_vec(&report).map_err(|_| CONFIG)?;
    if encoded.len() as u64 > REPORT_LIMIT {
        return Err(CONFIG);
    }
    publish(
        &published,
        [first_config, next_config],
        &original,
        cfg.group,
        digest(&cfg)?,
        &encoded,
        cfg.sensor_trigger.map(|trigger| target_manifest::Sensor {
            trigger,
            native_db: cfg.native_db,
            artifact_root: cfg.artifact_root,
            daily_predecessor: cfg.daily_predecessor,
            initial_declaration_digest: cfg.initial_declaration_digest,
            required_pass: cfg.required_pass,
            required_correction_pass: cfg.required_correction_pass,
        }),
    )?;
    Ok(report)
}

fn binding_config(
    cfg: &Config,
    deployment: &Deployment,
    invocation: &InvocationId,
    intent: &ProtectedConsumptionIntent,
) -> Result<BindingConfig, Error> {
    Ok(BindingConfig {
        version: 2,
        namespace: deployment.namespace.clone(),
        incarnation: deployment.incarnation.clone(),
        run: invocation.run.clone(),
        revision: invocation.revision.clone(),
        task: invocation.task.clone(),
        intent: intent.canonical_json(),
        destination: serde_json::to_string(&DestinationSelection {
            adapter: destination::ADAPTER.into(),
            destination_scope: intent.scope_digest(),
            resource: cfg.resource.clone(),
        })
        .map_err(|_| CONFIG)?,
        roles: cfg.roles.clone(),
    })
}

// One no-replace rename publishes the target, association and original report
// together, from an inaccessible stage on the same filesystem.
fn publish(
    published: &Path,
    bindings: [BindingConfig; 2],
    original: &Binding,
    group: u32,
    profile: String,
    report: &[u8],
    sensor: Option<target_manifest::Sensor>,
) -> Result<(), Error> {
    let authority = published.parent().ok_or(CONFIG)?;
    let scratch = authority.join(format!(".orders-merge-stage-{}", std::process::id()));
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&scratch)
        .map_err(|_| CONFIG)?;
    let scratch = Stage(scratch);
    let stage = scratch.0.join("pair");
    let target = stage.join("target");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&stage)
        .map_err(|_| CONFIG)?;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&target)
        .map_err(|_| CONFIG)?;
    let db = stage.join(TARGET);
    destination::initialize(&db, &original.identity)?;
    let uid = Some(Uid::from_raw(original.roles.operator_uid));
    let group = Gid::from_raw(group);
    let db_file = File::open(&db).map_err(|_| CONFIG)?;
    fchown(&db_file, uid, Some(group)).map_err(|_| CONFIG)?;
    fchmod(&db_file, Mode::from_raw_mode(0o640)).map_err(|_| CONFIG)?;
    db_file.sync_all().map_err(|_| CONFIG)?;
    let meta = db_file.metadata().map_err(|_| CONFIG)?;
    let mut retained = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(stage.join(REPORT))
        .map_err(|_| CONFIG)?;
    retained.write_all(report).map_err(|_| CONFIG)?;
    fchmod(&retained, Mode::from_raw_mode(0o400)).map_err(|_| CONFIG)?;
    retained.sync_all().map_err(|_| CONFIG)?;
    target_manifest::create(
        &stage.join(MANIFEST),
        &published.join(TARGET),
        &meta,
        bindings,
        profile,
        report,
        sensor,
    )?;
    directory(&target, uid, group, 0o2750)?;
    directory(&stage, None, group, 0o750)?;
    renameat_with(CWD, &stage, CWD, published, RenameFlags::NOREPLACE).map_err(|_| CONFIG)?;
    File::open(authority)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| CONFIG)?;
    File::open(&scratch.0)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| CONFIG)
}

fn directory(path: &Path, user: Option<Uid>, group: Gid, mode: u32) -> Result<(), Error> {
    let dir = File::open(path).map_err(|_| CONFIG)?;
    fchown(&dir, user, Some(group)).map_err(|_| CONFIG)?;
    fchmod(&dir, Mode::from_raw_mode(mode)).map_err(|_| CONFIG)?;
    dir.sync_all().map_err(|_| CONFIG)
}

struct Stage(PathBuf);

impl Drop for Stage {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
