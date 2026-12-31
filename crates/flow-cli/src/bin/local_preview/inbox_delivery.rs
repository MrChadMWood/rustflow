//! Private one-shot operator entry in the ordinary local wheel. Existing DBs
//! and trusted configuration only; no provisioner or consumer discovery loop.
use super::{Error, Result, write_response};
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    identity::blob_digest,
    native_consumption::ConsumptionScope,
    native_selection::ExactCaptureRequest,
    native_task::{Deployment, InvocationId, TaskCommands},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_runtime::{
    capture_inbox::{InboxBinding, InboxDelivery},
    destination_inbox::InboxRecovery,
    operator_recovery::unix_inbox::trusted_parents,
    protected_consumption::{DispatchResult, HeldLookup},
};
use flow_store::native_artifacts::unbounded_deadline;
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        OrderedCaptureBoundary,
        capture_order::{
            CaptureOrderSuffix, CompletedEmptyOrder, DenseCalendarOrder, EmptyPredecessorCondition,
        },
    },
};
use serde::Deserialize;
use serde_json::json;
use std::{
    ffi::OsString,
    fs::{self, Metadata, OpenOptions},
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

#[path = "inbox_capture.rs"]
mod capture;
#[path = "inbox_pending.rs"]
mod pending;
#[path = "capture_workspace.rs"]
pub(super) mod workspace;

const CONFIG_LIMIT: u64 = 96 * 1024;
const BYTE_LIMIT: u64 = 1024 * 1024;
const LOCAL_INBOX_RUN: &str = "local-preview-inbox-v1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    native_db: PathBuf,
    inbox_db: PathBuf,
    artifact_root: PathBuf,
    namespace: String,
    incarnation: String,
    revision: String,
    task: String,
    selection: String,
    destination_scope: String,
    resource: String,
    byte_limit: u64,
    #[serde(default)]
    order: Option<Order>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Order {
    Initial {
        first: Boundary,
        #[serde(default)]
        calendar: Option<DenseCalendarOrder>,
    },
    After {
        prior: Boundary,
        first: Boundary,
        #[serde(default)]
        calendar: Option<DenseCalendarOrder>,
    },
    /// A strict scope rooted at exact completed-empty source coverage of
    /// `prior_window` (`empty`); `first` is the next nonempty batch, in
    /// `next_window`. The condition is the scope's declared predicate over
    /// that empty poll: task success is satisfied by it, a required
    /// materialization is not. Later units use ordinary `after` orders.
    AfterCompletedEmpty {
        empty: Boundary,
        first: Boundary,
        prior_window: String,
        next_window: String,
        condition: Condition,
    },
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum Condition {
    TaskSuccess,
    Materialization,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Boundary {
    revision: i64,
    commit: String,
}

impl Boundary {
    fn as_native(&self) -> InitialBoundary<'_> {
        InitialBoundary {
            revision: self.revision,
            commit: &self.commit,
        }
    }
}

impl Order {
    fn first(&self) -> InitialBoundary<'_> {
        let (Self::Initial { first, .. }
        | Self::After { first, .. }
        | Self::AfterCompletedEmpty { first, .. }) = self;
        first.as_native()
    }

    fn calendar(&self) -> Option<&DenseCalendarOrder> {
        match self {
            Self::Initial { calendar, .. } | Self::After { calendar, .. } => calendar.as_ref(),
            Self::AfterCompletedEmpty { .. } => None,
        }
    }

    /// The exact native completed-empty order of an empty-origin scope.
    fn empty_order(&self) -> Option<CompletedEmptyOrder> {
        let Self::AfterCompletedEmpty {
            prior_window,
            next_window,
            condition,
            ..
        } = self
        else {
            return None;
        };
        Some(CompletedEmptyOrder {
            prior_window: prior_window.clone(),
            next_window: next_window.clone(),
            condition: match condition {
                Condition::TaskSuccess => EmptyPredecessorCondition::TaskSuccess,
                Condition::Materialization => EmptyPredecessorCondition::Materialization,
            },
        })
    }

    fn boundary<'a>(
        &'a self,
        empty: Option<&'a CompletedEmptyOrder>,
    ) -> OrderedCaptureBoundary<'a> {
        let edge = match self {
            Self::Initial { .. } => None,
            Self::After { prior, first, .. } => Some(CaptureOrderSuffix {
                prior: prior.as_native(),
                first: first.as_native(),
            }),
            Self::AfterCompletedEmpty { first, .. } => {
                // Without its order the empty-origin declaration is unbuildable;
                // an `Initial` recipe here would be refused by the bound policy.
                return empty.map_or(OrderedCaptureBoundary::Initial, |order| {
                    OrderedCaptureBoundary::AfterCompletedEmpty {
                        order,
                        next: first.as_native(),
                    }
                });
            }
        };
        match (self.calendar(), edge) {
            (Some(calendar), edge) => OrderedCaptureBoundary::Dense { calendar, edge },
            (None, None) => OrderedCaptureBoundary::Initial,
            (None, Some(edge)) => OrderedCaptureBoundary::After(edge),
        }
    }

    // The initial native recipe has no edge; authenticate the supplied
    // origin/first descriptor against the exact singleton as well.
    fn check_first(
        &self,
        store: &flow_store::native_task::SqliteTaskStore,
        exact: &ExactCaptureRequest,
    ) -> Result<()> {
        let first = self.first();
        let selection = store
            .plan_capture_inputs(&exact.as_request())
            .map_err(|_| Error::InboxConfig)?;
        if !matches!(selection.batches(), [selected] if selected.batch.capture.revision() == Some(first.revision)
            && selected.batch.commit == first.commit && selected.batch.materializations.len() == 1)
        {
            return Err(Error::InboxConfig);
        }
        Ok(())
    }
}

pub(super) fn execute(args: impl Iterator<Item = OsString>) -> Result<u8> {
    let mut args = args;
    let mode = args.next().ok_or(Error::Usage)?;
    let path = args.next().ok_or(Error::Usage)?;
    if args.next().is_some() {
        return Err(Error::Usage);
    }
    let mode = mode.to_str().ok_or(Error::Usage)?;
    let uid = rustix::process::geteuid().as_raw();
    if mode == "capture" {
        return capture::accept(Path::new(&path), uid);
    }
    if mode == "pending" {
        return pending::inspect(Path::new(&path), uid);
    }
    if !matches!(mode, "bind" | "submit" | "run" | "resolve" | "observe") {
        return Err(Error::Usage);
    }
    let config = read_config(Path::new(&path), uid)?;
    let deployment = Deployment {
        namespace: config.namespace,
        incarnation: config.incarnation,
    };
    let id = InvocationId {
        run: LOCAL_INBOX_RUN.into(),
        revision: config.revision,
        task: config.task,
    };
    if config.version != 1 || !id.is_valid() || !(1..=BYTE_LIMIT).contains(&config.byte_limit) {
        return Err(Error::InboxConfig);
    }
    let exact =
        ExactCaptureRequest::parse_retained(&config.selection).map_err(|_| Error::InboxConfig)?;
    let request = exact.as_request();
    let scope = ConsumptionScope::new(
        &deployment.namespace,
        request.consumer,
        request.target,
        request.target_incarnation,
        request.generation,
    )
    .map_err(|_| Error::InboxConfig)?;
    if scope.digest() != config.destination_scope {
        return Err(Error::InboxConfig);
    }
    let key = |name: &str| StableKey::new(name).map_err(|_| Error::InboxConfig);
    let writes = WriteSet::new(
        key(&deployment.namespace)?,
        &[WriteScope::Resource(key(&config.resource)?)],
    )
    .map_err(|_| Error::InboxConfig)?;
    validate_file(&config.native_db, uid)?;
    let binding = || InboxBinding {
        deployment: &deployment,
        path: &config.inbox_db,
        scope: &scope,
        writes: &writes,
    };
    let definition = || blob_digest(b"rustflow/internal-local-inbox-delivery/v1");
    let empty_order = config.order.as_ref().and_then(Order::empty_order);
    if matches!(mode, "bind" | "submit") {
        validate_file(&config.inbox_db, uid)?;
        InboxRecovery::open(&config.inbox_db, &config.destination_scope, writes.clone())
            .map_err(|_| Error::InboxConfig)?;
        let mut store = super::store::open_sqlite_worker(&config.native_db, &deployment)?;
        if mode == "bind" {
            if let Some(order @ Order::AfterCompletedEmpty { empty, .. }) = &config.order {
                // The selection policy must be the completed-empty order itself,
                // so a later declaration cannot swap the predicate.
                let native = empty_order.as_ref().ok_or(Error::InboxConfig)?;
                if native.policy_digest().as_deref() != Some(request.policy) {
                    return Err(Error::InboxConfig);
                }
                order.check_first(&store, &exact)?;
                store
                    .bind_ordered_scope_after_completed_empty(
                        &deployment,
                        &scope,
                        request.source,
                        empty.as_native(),
                        native,
                    )
                    .map_err(|_| Error::InboxUnconfirmed)?;
                write_response(&json!({"version":1,"status":"bound"}))?;
                return Ok(0);
            }
            let Some(order @ Order::Initial { first, calendar }) = &config.order else {
                return Err(Error::InboxConfig);
            };
            order.check_first(&store, &exact)?;
            if let Some(calendar) = calendar {
                // The selection policy must be the dense calendar itself.
                if calendar.policy_digest().as_deref() != Some(request.policy) {
                    return Err(Error::InboxConfig);
                }
                store.bind_dense_ordered_capture_scope(
                    &deployment,
                    &scope,
                    request.source,
                    first.as_native(),
                    calendar,
                )
            } else {
                store.bind_ordered_capture_scope(
                    &deployment,
                    &scope,
                    request.source,
                    request.policy,
                    first.as_native(),
                )
            }
            .map_err(|_| Error::InboxUnconfirmed)?;
            write_response(&json!({"version":1,"status":"bound"}))?;
            return Ok(0);
        }
        if let Some(order) = &config.order {
            order.check_first(&store, &exact)?;
            InboxDelivery::submit_ordered(
                &mut store,
                binding(),
                id,
                definition(),
                &exact,
                order.boundary(empty_order.as_ref()),
            )
        } else {
            InboxDelivery::submit(&mut store, binding(), id, definition(), &exact)
        }
        .map_err(|_| Error::InboxUnconfirmed)?;
        write_response(&json!({"version":1,"status":"submitted"}))?;
        return Ok(0);
    }
    let reader = super::store::open_sqlite_read_only(&config.native_db)?;
    let plan = if let Some(order) = &config.order {
        InboxDelivery::recover_ordered(
            &reader,
            binding(),
            &id,
            &definition(),
            &exact,
            order.boundary(empty_order.as_ref()),
            order.first(),
        )
        .map_err(|_| Error::InboxConfig)?
        .ok_or(Error::InboxConfig)?
    } else {
        InboxDelivery::recover(&reader, binding(), &id, &exact)
            .map_err(|_| Error::InboxConfig)?
            .ok_or(Error::InboxConfig)?
    };
    if let Some(receipt) = plan
        .accepted(&reader)
        .map_err(|_| Error::InboxUnconfirmed)?
    {
        return accepted(&receipt.completion.commit);
    }
    if mode == "resolve" {
        return unconfirmed("unconfirmed");
    }
    validate_file(&config.inbox_db, uid)?;
    if mode == "observe" {
        return unconfirmed(
            match plan
                .observe_hold(&reader)
                .map_err(|_| Error::InboxUnconfirmed)?
            {
                HeldLookup::Confirmed { .. } => "held_delivery_verified",
                HeldLookup::Unresolved(_) => "held_unresolved",
                HeldLookup::NoHeldConsumption => "unconfirmed",
            },
        );
    }
    trusted_parents(&config.artifact_root, uid).map_err(|_| Error::InboxConfig)?;
    let artifacts = LocalArtifacts::open(&config.artifact_root, &deployment.namespace)
        .map_err(|_| Error::Artifact)?;
    let mut store = super::store::open_sqlite_worker(&config.native_db, &deployment)?;
    let worker = store
        .register_worker("local-inbox-delivery")
        .map_err(|_| Error::InboxUnconfirmed)?;
    match plan.run(
        &mut store,
        &worker,
        60_000,
        &artifacts,
        config.byte_limit,
        unbounded_deadline(),
    ) {
        Ok(DispatchResult::Accepted(receipt)) => accepted(&receipt.completion.commit),
        Ok(DispatchResult::NotAdmitted) => unconfirmed("not_admitted"),
        Ok(DispatchResult::Uncertain) | Err(_) => Err(Error::InboxUnconfirmed),
    }
}

fn accepted(commit: &str) -> Result<u8> {
    write_response(&json!({"version":1,"status":"accepted","commit":commit}))?;
    Ok(0)
}

fn unconfirmed(status: &str) -> Result<u8> {
    write_response(&json!({"version":1,"status":status}))?;
    Ok(1)
}

fn private(m: &Metadata, uid: u32) -> Result<()> {
    if !m.is_file() || m.uid() != uid || m.mode() & 0o077 != 0 {
        return Err(Error::InboxConfig);
    }
    Ok(())
}

fn validate_file(path: &Path, uid: u32) -> Result<()> {
    trusted_parents(path, uid).map_err(|_| Error::InboxConfig)?;
    let parent = fs::symlink_metadata(path.parent().ok_or(Error::InboxConfig)?)
        .map_err(|_| Error::InboxConfig)?;
    if parent.uid() != uid || parent.mode() & 0o022 != 0 {
        return Err(Error::InboxConfig);
    }
    private(
        &fs::symlink_metadata(path).map_err(|_| Error::InboxConfig)?,
        uid,
    )
}

fn read_config(path: &Path, uid: u32) -> Result<Config> {
    read_private_json(path, uid)
}

fn read_private_json<T: serde::de::DeserializeOwned>(path: &Path, uid: u32) -> Result<T> {
    validate_file(path, uid)?;
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(path)
        .map_err(|_| Error::InboxConfig)?;
    private(&file.metadata().map_err(|_| Error::InboxConfig)?, uid)?;
    let mut bytes = Vec::new();
    (&mut file)
        .take(CONFIG_LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error::InboxConfig)?;
    if bytes.len() as u64 > CONFIG_LIMIT {
        return Err(Error::InboxConfig);
    }
    serde_json::from_slice(&bytes).map_err(|_| Error::InboxConfig)
}
