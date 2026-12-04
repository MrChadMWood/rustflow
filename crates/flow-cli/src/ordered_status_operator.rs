//! Private installed read of one owner-pinned PostgreSQL ordered S3 input.
use crate::{private_operator_config::read_private_config, private_postgres_reader::SocketReader};
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    Error,
    native_consumption::ConsumptionScope,
    native_hold::HoldReason,
    native_selection::ExactCaptureRequest,
    native_task::{Deployment, InvocationId, valid_digest, valid_key},
    protected_admission::{MAX_WRITE_SCOPES, StableKey, WriteScope, WriteSet},
};
use flow_store::native_task::capture_order::CaptureOrderSuffix;
use flow_store_postgres::{
    OrderedCaptureBoundary, OrderedConsumptionPins, OrderedConsumptionStatus, PostgresTasks,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path, sync::mpsc, thread, time::Duration};

const INVALID: Error = Error("INVALID_ORDERED_STATUS_CONFIG");
const SOURCE: Error = Error("ORDERED_STATUS_SOURCE_REFUSED");
const SELECTION: Error = Error("ORDERED_STATUS_SELECTION_REFUSED");
const UNCONFIRMED: Error = Error("ORDERED_STATUS_NO_RECEIPT_OR_HOLD");
// Room for the maximum exact singleton recipe and complete partition scopes.
const CONFIG_LIMIT: u64 = 160 * 1024;
const REQUEST_LIMIT: Duration = Duration::from_secs(12);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    version: u8,
    source: SocketReader,
    namespace: String,
    incarnation: String,
    run: String,
    revision: String,
    task: String,
    definition: String,
    selection: String,
    destination_scope: String,
    order: Order,
    writes: Vec<WritePin>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Order {
    Initial { first: Pin },
    After { prior: Pin, first: Pin },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pin {
    revision: i64,
    commit: String,
}

impl Pin {
    fn native(&self) -> Result<InitialBoundary<'_>, Error> {
        if self.revision <= 0 || !valid_key(&self.commit) {
            return Err(INVALID);
        }
        Ok(InitialBoundary {
            revision: self.revision,
            commit: &self.commit,
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum WritePin {
    Resource { resource: String },
    Asset { asset: String },
    AssetPartition { asset: String, partition: String },
}

fn key(value: &str) -> Result<StableKey, Error> {
    StableKey::new(value).map_err(|_| INVALID)
}

impl WritePin {
    fn native(&self) -> Result<WriteScope, Error> {
        Ok(match self {
            Self::Resource { resource } => WriteScope::Resource(key(resource)?),
            Self::Asset { asset } => WriteScope::Asset {
                asset: key(asset)?,
                partition: None,
            },
            Self::AssetPartition { asset, partition } => WriteScope::Asset {
                asset: key(asset)?,
                partition: Some(key(partition)?),
            },
        })
    }
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [mode, path] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    if mode != "resolve" {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    // The synchronous driver's connect timeout does not cover stalled startup
    // or reads. This one-shot process exits on deadline without replying with a
    // result; the read thread has no possible write or retry path.
    let path = path.clone();
    let (send, receive) = mpsc::sync_channel(1);
    thread::Builder::new()
        .spawn(move || {
            let _ = send.send(resolve(Path::new(&path)));
        })
        .map_err(|_| SOURCE)?;
    receive.recv_timeout(REQUEST_LIMIT).map_err(|_| SOURCE)?
}

fn resolve(path: &Path) -> Result<Value, Error> {
    let p: Profile = read_private_config(path, rustix::process::geteuid().as_raw(), CONFIG_LIMIT)
        .map_err(|_| INVALID)?;
    let deployment = Deployment {
        namespace: p.namespace,
        incarnation: p.incarnation,
    };
    let id = InvocationId {
        run: p.run,
        revision: p.revision,
        task: p.task,
    };
    if p.version != 1
        || !p.source.is_valid()
        || !valid_key(&deployment.incarnation)
        || !id.is_valid()
        || !valid_digest(&p.definition)
        || !(1..=MAX_WRITE_SCOPES).contains(&p.writes.len())
    {
        return Err(INVALID);
    }
    let exact = ExactCaptureRequest::parse_retained(&p.selection).map_err(|_| INVALID)?;
    let request = exact.as_request();
    if !matches!(request.exact_inputs, Some([_])) {
        return Err(INVALID);
    }
    let scope = ConsumptionScope::new(
        &deployment.namespace,
        request.consumer,
        request.target,
        request.target_incarnation,
        request.generation,
    )
    .map_err(|_| INVALID)?;
    if scope.digest() != p.destination_scope {
        return Err(INVALID);
    }
    let writes = WriteSet::new(
        key(&deployment.namespace)?,
        &p.writes
            .iter()
            .map(WritePin::native)
            .collect::<Result<Vec<_>, _>>()?,
    )
    .map_err(|_| INVALID)?;
    let (first, boundary) = match &p.order {
        Order::Initial { first } => (first.native()?, OrderedCaptureBoundary::Initial),
        Order::After { prior, first } => {
            let first = first.native()?;
            (
                first,
                OrderedCaptureBoundary::After(CaptureOrderSuffix {
                    prior: prior.native()?,
                    first,
                }),
            )
        }
    };
    let pins = OrderedConsumptionPins {
        deployment: &deployment,
        id: &id,
        definition: &p.definition,
        scope: &scope,
        exact: &exact,
        boundary,
        first,
        writes: &writes,
    };
    let mut client = p.source.connect("rustflow_ordered_status", SOURCE)?;
    match PostgresTasks::resolve_ordered_s3_status(&mut client, &pins)
        .map_err(|_| SELECTION)?
        .ok_or(UNCONFIRMED)?
    {
        OrderedConsumptionStatus::Accepted(receipt) => Ok(json!({
            "version": 1, "status": "accepted", "launch_permitted": false, "receipt": receipt
        })),
        OrderedConsumptionStatus::Held { hold, fence } => {
            let reason = match hold.summary.reason {
                HoldReason::PriorDispatchUnresolved => "prior_dispatch_unresolved",
                HoldReason::CancelledAfterAdmission => "cancelled_after_admission",
                HoldReason::AcceptedFailure { .. } => return Err(SELECTION),
            };
            Ok(json!({
                "version": 1, "status": "held", "launch_permitted": false,
                "hold": { "fence": fence, "generation": hold.summary.generation,
                          "reason": reason, "writes": p.writes }
            }))
        }
    }
}
