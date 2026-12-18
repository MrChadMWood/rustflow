//! Dedicated PostgreSQL ordering joined to a separately provisioned local inbox.

use super::*;
use flow_core::capture_order::{InitialBoundary, OrderRefusal};
use flow_model::{
    native_consumption::ConsumptionScope,
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_runtime::{
    capture_inbox::{
        InboxBinding, dispatch_ordered_local_inbox, dispatch_ordered_local_landing,
        orders_inbox_reader,
    },
    protected_consumption::{Dispatch, DispatchError, DispatchResult},
};
use flow_store::{
    destination_inbox::{Inbox, orders},
    native_task::{
        OrderedCaptureBoundary, OrderedCaptureLoad,
        capture_order::{
            CaptureOrderSuffix, CompletedEmptyOrder, EmptyPredecessorCondition,
            atomic_group_operation,
        },
    },
};
use flow_store_postgres::{
    LOCAL_ORDERS_INBOX, LOCAL_ORDERS_MERGE, MergeSensorWake, OrderedConsumptionPins,
    OrderedConsumptionStatus,
};
use std::{collections::BTreeMap, num::NonZeroU64};

const LEASE_MS: u32 = 10_000;
const PLAIN_READER: &[u8] = b"rustflow/local-orders-inbox-identity-reader/v1";

#[path = "ordered_placement.rs"]
mod ordered_placement;
#[path = "reconcile.rs"]
mod reconcile;
#[path = "remote_postgres.rs"]
mod remote_postgres;

/// The fixed destination policy digest of one stock ordered target.
fn target_policy(target: Option<orders::Target>) -> String {
    match target {
        Some(orders::Target::Audit) => blob_digest(
            format!(
                "rustflow/normalize-orders-nullable-currency/v1\0{}",
                orders::target_schema()
            )
            .as_bytes(),
        ),
        Some(orders::Target::Merge) => blob_digest(
            format!(
                "rustflow/merge-orders-nullable-currency/v1\0{}",
                orders::merge::target_schema()
            )
            .as_bytes(),
        ),
        None => blob_digest(b"rustflow/local-postgres-stock-orders-inbox-policy/v1"),
    }
}

/// The exact executable definition digest of one stock ordered target.
fn target_definition(target: Option<orders::Target>) -> String {
    if target.is_some() {
        let policy = target_policy(target);
        blob_digest(format!("rustflow/normalized-orders-inbox-definition/v1\0{policy}").as_bytes())
    } else {
        blob_digest(b"rustflow/local-postgres-stock-orders-inbox-definition/v1")
    }
}

struct Landing {
    receipt: Receipt,
    materialization: String,
    schema: String,
    revision: i64,
}

impl Landing {
    fn read(store: &PostgresTasks, issued: &Issued) -> Result<Self> {
        if &issued.plan.deployment != store.deployment() {
            return Err(Error::CaptureConfig);
        }
        let state = store.read_local_owned_orders_capture(
            &issued.invocation,
            &issued.predecessor,
            &issued.capture,
        )?;
        let Some((receipt, [output])) = state.accepted() else {
            return Err(Error::CaptureConfig);
        };
        Ok(Self {
            receipt: receipt.clone(),
            materialization: output.id.clone(),
            schema: issued.capture.schema.clone(),
            revision: issued.capture.revision().ok_or(Error::CaptureConfig)?,
        })
    }

    fn boundary(&self) -> InitialBoundary<'_> {
        InitialBoundary {
            revision: self.revision,
            commit: &self.receipt.completion.commit,
        }
    }
}

/// An exact accepted completed-empty orders poll rooting a strict scope.
struct EmptyOrigin {
    receipt: Receipt,
    revision: i64,
}

impl EmptyOrigin {
    fn read(store: &PostgresTasks, issued: &Issued) -> Result<Self> {
        if &issued.plan.deployment != store.deployment() {
            return Err(Error::CaptureConfig);
        }
        let state = store.read_local_owned_orders_capture(
            &issued.invocation,
            &issued.predecessor,
            &issued.capture,
        )?;
        let Some((receipt, [])) = state.accepted() else {
            return Err(Error::CaptureConfig);
        };
        Ok(Self {
            receipt: receipt.clone(),
            revision: issued.capture.revision().ok_or(Error::CaptureConfig)?,
        })
    }

    fn boundary(&self) -> InitialBoundary<'_> {
        InitialBoundary {
            revision: self.revision,
            commit: &self.receipt.completion.commit,
        }
    }
}

pub(super) fn execute(
    operation: &str,
    root: &Path,
    args: &[String],
    endpoint: &SocketEndpoint,
    uid: u32,
) -> Result<u8> {
    // A stock PostgreSQL destination configured by environment DSNs replaces
    // the local inbox path operand for a strict plain delivery.
    let (remote, args) = match args {
        [mode, rest @ ..] if mode == "remote-postgres" => (true, rest),
        _ => (false, args),
    };
    let (target, reader_name, args) = match args {
        [mode, reader, rest @ ..] if mode == "normalize-orders" => {
            (Some(orders::Target::Audit), reader.as_str(), rest)
        }
        [mode, reader, rest @ ..] if mode == "merge-orders" => {
            (Some(orders::Target::Merge), reader.as_str(), rest)
        }
        _ => (None, "", args),
    };
    let (sensor, args) = match args {
        [mode, evaluation, rest @ ..] if mode == "sensor-handoff" => {
            if target != Some(orders::Target::Merge) {
                return Err(Error::InboxConfig);
            }
            (Some(evaluation.as_str()), rest)
        }
        _ => (None, args),
    };
    let (worker_incarnation, args) = match args {
        [mode, worker, rest @ ..] if mode == "placed-worker" => {
            if operation != "ordered-deliver" || sensor.is_some() {
                return Err(Error::Usage);
            }
            (Some(worker.as_str()), rest)
        }
        _ => (None, args),
    };
    // An explicitly declared atomic group contract on the plain stock inbox:
    // `atomic-group <k>` names k further member plans in source order after
    // the first. Strict per-batch delivery stays the default.
    let (group, args) = match args {
        [mode, count, rest @ ..] if mode == "atomic-group" => {
            let count: usize = count.parse().map_err(|_| Error::Usage)?;
            if target.is_some() || sensor.is_some() || count >= rest.len() {
                return Err(Error::InboxConfig);
            }
            let (members, rest) = rest.split_at(count);
            (Some(members), rest)
        }
        _ => (None, args),
    };
    let grouped = group.is_some();
    if remote && (target.is_some() || sensor.is_some() || worker_incarnation.is_some() || grouped) {
        return Err(Error::InboxConfig);
    }
    // A strict plain-inbox scope rooted at an explicitly empty poll:
    // `after-empty EMPTY SUCCESSOR PREDICATE`. The predicate over that poll
    // (`task-success` or `materialization`) is part of the scope policy.
    let (empty_origin, args) = match args {
        [mode, empty, successor, predicate, rest @ ..] if mode == "after-empty" => {
            if target.is_some() || sensor.is_some() || grouped {
                return Err(Error::InboxConfig);
            }
            let condition = match predicate.as_str() {
                "task-success" => EmptyPredecessorCondition::TaskSuccess,
                "materialization" => EmptyPredecessorCondition::Materialization,
                _ => return Err(Error::Usage),
            };
            (Some((empty, successor, condition)), rest)
        }
        _ => (None, args),
    };
    if remote && empty_origin.is_some() {
        return Err(Error::InboxConfig);
    }
    let (plan, rest) = args.split_first().ok_or(Error::Usage)?;
    let issued = load(plan.as_ref(), uid)?;
    if operation == "ordered-placement" {
        let ([config], None, None, "") = (rest, target, sensor, reader_name) else {
            return Err(Error::Usage);
        };
        return ordered_placement::activate(&issued, Path::new(config), endpoint, uid);
    }
    let deployment = &issued.plan.deployment;
    let reader = PostgresTasks::attach(endpoint.connect(true)?, deployment.clone())?;
    let landing = Landing::read(&reader, &issued)?;
    let empty_origin = match empty_origin {
        Some((empty, successor, condition)) => {
            let empty = load(empty.as_ref(), uid)?;
            let successor = load(successor.as_ref(), uid)?;
            if &empty.plan.deployment != deployment || &successor.plan.deployment != deployment {
                return Err(Error::CaptureConfig);
            }
            let order = CompletedEmptyOrder {
                prior_window: empty.capture.window.clone(),
                next_window: successor.capture.window.clone(),
                condition,
            };
            Some((EmptyOrigin::read(&reader, &empty)?, order))
        }
        None => None,
    };
    let mut members = vec![];
    for member in group.unwrap_or_default() {
        let member = load(member.as_ref(), uid)?;
        if &member.plan.deployment != deployment {
            return Err(Error::CaptureConfig);
        }
        members.push(Landing::read(&reader, &member)?);
    }
    let kind = if target == Some(orders::Target::Merge) {
        LOCAL_ORDERS_MERGE
    } else {
        LOCAL_ORDERS_INBOX
    };
    let policy = match &empty_origin {
        Some((_, order)) => order.policy_digest().ok_or(Error::InboxConfig)?,
        None => target_policy(target),
    };
    let writes = WriteSet::new(
        StableKey::new(&deployment.namespace).map_err(|_| Error::InboxConfig)?,
        &[WriteScope::Resource(
            StableKey::new(kind).map_err(|_| Error::InboxConfig)?,
        )],
    )
    .map_err(|_| Error::InboxConfig)?;
    let scope = |incarnation: &str| {
        ConsumptionScope::new(
            &deployment.namespace,
            kind,
            kind,
            incarnation,
            NonZeroU64::MIN,
        )
        .map_err(|_| Error::InboxConfig)
    };

    if operation == "ordered-init" {
        let inbox = match (remote, rest) {
            (false, [inbox]) => Some(Path::new(inbox)),
            (true, []) => None,
            _ => return Err(Error::Usage),
        };
        if sensor.is_some() || !reader_name.is_empty() || !members.is_empty() {
            return Err(Error::Usage);
        }
        if let Some(inbox) = inbox {
            super::super::super::trusted_parents(inbox, uid).map_err(|_| Error::InboxConfig)?;
            if !fs::symlink_metadata(inbox)
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
            {
                return Err(Error::InboxConfig);
            }
        }
        let remote_writer = remote
            .then(|| remote_postgres::Endpoint::from_env(remote_postgres::WRITER_DSN))
            .transpose()?;
        let mut nonce = [0; 16];
        fs::File::open("/dev/urandom")
            .and_then(|mut file| file.read_exact(&mut nonce))
            .map_err(|_| Error::Native)?;
        let incarnation = hex(&nonce);
        let scope = scope(&incarnation)?;
        let mut writer = PostgresTasks::attach(endpoint.connect(false)?, deployment.clone())?;
        if let Some((origin, order)) = &empty_origin {
            writer.bind_ordered_scope_after_completed_empty(
                deployment,
                &scope,
                orders_snapshot::STREAM,
                origin.boundary(),
                order,
            )?;
        } else if grouped {
            writer.bind_grouped_ordered_capture_scope(
                deployment,
                &scope,
                orders_snapshot::STREAM,
                &policy,
                landing.boundary(),
            )?;
        } else {
            writer.bind_ordered_capture_scope(
                deployment,
                &scope,
                orders_snapshot::STREAM,
                &policy,
                landing.boundary(),
            )?;
        }
        match (inbox, &remote_writer) {
            (Some(inbox), _) => match target {
                Some(target) => {
                    Inbox::initialize_orders(inbox, &scope.digest(), &writes, target).map(drop)
                }
                None => Inbox::initialize(inbox, &scope.digest(), &writes).map(drop),
            }
            .map_err(|_| Error::InboxConfig)?,
            (None, Some(writer)) => remote_postgres::initialize(writer, &scope, &writes)?,
            (None, None) => return Err(Error::Usage),
        }
        let mut bound = json!({
            "version": 1, "status": "bound", "target_incarnation": incarnation,
            "acceptance": if grouped { "atomic-group-in-source-order" } else { "strict-per-batch" },
            "order": "previous-nonempty-source-acceptance",
            "capture_receipt": landing.receipt,
            // Pins for `capture pending --postgres` in this target's scope.
            "consumer": kind, "target": kind, "policy": policy,
        });
        if target.is_none() {
            bound["reader"] = json!(blob_digest(PLAIN_READER));
        }
        if let Some((origin, order)) = &empty_origin {
            bound["empty_origin"] = json!({
                "receipt": origin.receipt,
                "predicate": match order.condition {
                    EmptyPredecessorCondition::TaskSuccess => "task-success",
                    EmptyPredecessorCondition::Materialization => "materialization",
                },
            });
        }
        write_response(&bound)?;
        return Ok(0);
    }

    if let ("ordered-sensor-wake", [incarnation, cut, revision]) = (operation, rest) {
        if target != Some(orders::Target::Merge)
            || grouped
            || sensor.is_some()
            || !valid_incarnation(incarnation)
        {
            return Err(Error::InboxConfig);
        }
        let columns: &[[_; 2]] = match reader_name {
            "orders-v1" => &orders_snapshot::V1,
            "orders-v2" => &orders_snapshot::V2,
            _ => return Err(Error::InboxConfig),
        };
        let schema = orders_snapshot::schema(&columns);
        let (_, reader) = orders_inbox_reader(&schema).ok_or(Error::InboxConfig)?;
        let writer = PostgresTasks::attach(endpoint.connect(false)?, deployment.clone())?;
        let result = writer.wake_local_merge_sensor(&MergeSensorWake {
            target_incarnation: incarnation,
            initial: landing.boundary(),
            policy: &policy,
            cut: cut.parse().map_err(|_| Error::InboxConfig)?,
            expected_revision: revision.parse().map_err(|_| Error::InboxConfig)?,
            schema: &schema,
            reader: &reader,
        })?;
        write_response(&json!({"version": 1, "wake": result}))?;
        return Ok(0);
    }

    let [incarnation, cut, prior, operands @ ..] = rest else {
        return Err(Error::Usage);
    };
    let path = match (operation, operands, remote) {
        ("ordered-status" | "ordered-recover", [], _) => None,
        ("ordered-reconcile", [_, _, _], false) | ("ordered-reconcile", [_, _], true) => None,
        ("ordered-deliver", [path], false) => Some(Path::new(path)),
        ("ordered-deliver", [], true) => None,
        _ => return Err(Error::Usage),
    };
    if !valid_incarnation(incarnation) {
        return Err(Error::InboxConfig);
    }
    let prior = if prior.is_empty() {
        None
    } else {
        Some(Landing::read(&reader, &load(prior.as_ref(), uid)?)?)
    };
    let first = landing.boundary();
    let boundary = || match (&prior, &empty_origin) {
        (Some(prior), _) => OrderedCaptureBoundary::After(CaptureOrderSuffix {
            prior: prior.boundary(),
            first,
        }),
        (None, Some((_, order))) => {
            OrderedCaptureBoundary::AfterCompletedEmpty { order, next: first }
        }
        (None, None) => OrderedCaptureBoundary::Initial,
    };
    let scope = scope(incarnation)?;
    let reader_pin = if target.is_some() {
        let (expected, digest) = orders_inbox_reader(&landing.schema).ok_or(Error::InboxConfig)?;
        if expected != reader_name {
            return Err(Error::InboxConfig);
        }
        digest
    } else {
        blob_digest(PLAIN_READER)
    };
    let reader_pins = target.map(|_| orders::ReaderPins {
        source_schema: landing.schema.clone(),
        reader: reader_pin.clone(),
    });
    let orders = target
        .zip(reader_pins.as_ref())
        .map(|(target, pins)| orders::Selection { target, pins });
    let readers = std::iter::once(&landing)
        .chain(&members)
        .map(|member| (member.schema.clone(), reader_pin.clone()))
        .collect::<BTreeMap<_, _>>();
    let inputs = &std::iter::once(&landing)
        .chain(&members)
        .map(|member| member.materialization.clone())
        .collect::<Vec<_>>();
    let last = members.last().unwrap_or(&landing).revision;
    let request = CaptureSelectionRequest {
        consumer: kind,
        target: kind,
        target_incarnation: incarnation,
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: orders_snapshot::STREAM,
        cut: cut.parse().map_err(|_| Error::InboxConfig)?,
        after: landing.revision - 1,
        limit: u32::try_from(inputs.len()).map_err(|_| Error::InboxConfig)?,
        readers: &readers,
        exact_inputs: Some(inputs),
    };
    let exact = ExactCaptureRequest::from_request(&request).map_err(|_| Error::InboxConfig)?;
    let operation_key = if grouped {
        atomic_group_operation(&scope, inputs).ok_or(Error::InboxConfig)?
    } else {
        scope
            .application_digest(&inputs[0])
            .map_err(|_| Error::InboxConfig)?
    };
    let id = InvocationId {
        run: kind.into(),
        revision: blob_digest(incarnation.as_bytes()),
        task: if grouped {
            format!("group-{}-{last}", landing.revision)
        } else {
            format!("orders-{}", landing.revision)
        },
    };
    let definition = target_definition(target);
    let pins = || OrderedConsumptionPins {
        deployment,
        id: &id,
        definition: &definition,
        scope: &scope,
        exact: &exact,
        boundary: boundary(),
        first,
        writes: &writes,
    };
    let status = || -> Result<Option<OrderedConsumptionStatus>> {
        Ok(PostgresTasks::resolve_local_orders_status(
            &mut endpoint.connect(true)?,
            &pins(),
        )?)
    };
    let submitted = if let Some(evaluation) = sensor {
        reader.require_local_merge_sensor(&pins(), evaluation)?;
        true
    } else {
        // A retained declaration with another edge, origin or predicate is a
        // definite refusal of this one, not an uncertain store failure.
        reader
            .matches_ordered_gated_consumption(
                deployment,
                &id,
                &definition,
                &scope,
                &exact,
                boundary(),
                first,
                &writes,
            )
            .map_err(refused)?
    };
    if operation == "ordered-reconcile" {
        let (source, attempt, generation) = match operands {
            [path, attempt, generation] => (reconcile::Source::Inbox(path), attempt, generation),
            [attempt, generation] => (reconcile::Source::RemotePostgres, attempt, generation),
            _ => return Err(Error::Usage),
        };
        if !submitted {
            return Err(Error::InboxUnconfirmed);
        }
        let selector = reconcile::Selector::new(source, attempt, generation, uid, orders)?;
        let settled = status()?.ok_or(Error::InboxUnconfirmed)?;
        return report(
            &landing.receipt,
            Some(reconcile::original(
                &reader, endpoint, &id, &scope, &selector, settled,
            )?),
            "unconfirmed",
        );
    }
    if submitted && let Some(settled) = status()? {
        return report(&landing.receipt, Some(settled), "unconfirmed");
    }
    if remote && operation == "ordered-deliver" {
        return deliver_remote(
            root,
            endpoint,
            deployment,
            &landing,
            &scope,
            &writes,
            &request,
            &operation_key,
            &RemotePins {
                id: &id,
                definition: &definition,
                exact: &exact,
                boundary: &boundary,
            },
            status,
        );
    }
    let Some(path) = path else {
        if operation == "ordered-recover" && submitted {
            let mut writer = PostgresTasks::attach(endpoint.connect(false)?, deployment.clone())?;
            writer.recover_expired(&id)?;
            return report(&landing.receipt, status()?, "unconfirmed");
        }
        return report(
            &landing.receipt,
            None,
            if submitted { "unconfirmed" } else { "unissued" },
        );
    };
    validate_file(path, uid)?;
    let cas = LocalArtifacts::open(&root.join("cas"), &deployment.namespace)
        .map_err(|_| Error::Artifact)?;
    let mut writer = PostgresTasks::attach(endpoint.connect(false)?, deployment.clone())?;
    // A placed delivery claims as an existing registered worker incarnation
    // approved by the active placement revision (see `ordered-placement`).
    let worker = match worker_incarnation {
        Some(worker) => worker.to_owned(),
        None => writer.register_worker("local-ordered-stock-inbox")?,
    };
    let mut denial = None;
    let result = dispatch_ordered_local_inbox(
        &mut writer,
        InboxBinding {
            deployment,
            path,
            scope: &scope,
            writes: &writes,
        },
        Dispatch {
            id: &id,
            worker: &worker,
            lease_ms: LEASE_MS,
            request: &request,
            operation: &operation_key,
            writes: &writes,
        },
        &cas,
        Instant::now() + Duration::from_secs(5),
        orders,
        |store, d, admission, intent| {
            if grouped {
                let load = OrderedCaptureLoad {
                    id: &id,
                    definition: &definition,
                    scope: &scope,
                    exact: &exact,
                    boundary: boundary(),
                    writes: &writes,
                };
                if worker_incarnation.is_some() {
                    store.submit_placed_grouped_ordered_gated_consumption(load)?;
                } else {
                    store.submit_grouped_ordered_gated_consumption(load)?;
                }
            } else if worker_incarnation.is_some() {
                store.submit_placed_ordered_gated_consumption(
                    id.clone(),
                    definition.clone(),
                    &scope,
                    &exact,
                    boundary(),
                    &writes,
                )?;
            } else if sensor.is_none() {
                store.submit_ordered_gated_consumption(
                    id.clone(),
                    definition.clone(),
                    &scope,
                    &exact,
                    boundary(),
                    &writes,
                )?;
            }
            // A placement denial rolls back the whole claim: no attempt,
            // epoch, operation key or reservation. Report it as not admitted.
            match store
                .reserve_ordered_gated_consumption(d.id, d.worker, d.lease_ms, admission, intent)
            {
                Err(flow_store_postgres::Error::PlacementDenied(reason)) => {
                    denial = Some(reason);
                    Ok(None)
                }
                other => other,
            }
        },
    )
    .map_err(definite_refusal)?;
    if let Some(reason) = denial {
        write_response(&json!({
            "version": 1, "status": "not_admitted", "capture_receipt": landing.receipt,
            "placement_denial": ordered_placement::denial_json(reason),
        }))?;
        return Ok(0);
    }
    match result {
        DispatchResult::Accepted(receipt) => report(
            &landing.receipt,
            Some(OrderedConsumptionStatus::Accepted(*receipt)),
            "unconfirmed",
        ),
        DispatchResult::NotAdmitted => report(&landing.receipt, status()?, "not_admitted"),
        DispatchResult::Uncertain => report(&landing.receipt, status()?, "unconfirmed"),
    }
}

/// A native refusal from the read-only preflight, or a domain rejection from
/// the declaration or reservation transaction (rolled back before any
/// dispatch grant), is definite. Every later failure, and any storage or
/// transport failure including a lost reply, stays unconfirmed.
fn definite_refusal(error: DispatchError<flow_store_postgres::Error>) -> Error {
    use flow_model::native_task::Rejection;
    match error {
        DispatchError::Preflight(flow_store_postgres::Error::OrderRefused(refusal))
        | DispatchError::Claim(flow_store_postgres::Error::OrderRefused(refusal)) => {
            Error::OrderRefused(refusal)
        }
        // The read-only preflight selection found the named landings are not
        // the exact adjacent nonempty landings at this cut.
        DispatchError::Preflight(flow_store_postgres::Error::Selection(_)) => {
            Error::OrderRefused(OrderRefusal::SelectionMismatch)
        }
        // A stale or absent worker registration or deployment refuses the
        // claim transaction; it is definite and not an ordering decision.
        DispatchError::Claim(flow_store_postgres::Error::Rejected(
            Rejection::Stale | Rejection::Inactive,
        )) => Error::PlacementRegistrationStale,
        // Another declaration or claim rejection before any dispatch grant.
        DispatchError::Preflight(flow_store_postgres::Error::Rejected(rejection))
        | DispatchError::Claim(flow_store_postgres::Error::Rejected(rejection)) => {
            refused(flow_store_postgres::Error::Rejected(rejection))
        }
        _ => Error::InboxUnconfirmed,
    }
}

/// A conflicting or invalid declaration or claim is a definite ordered
/// refusal. An inactive or stale deployment is an authority failure of the
/// selected database, not an ordering decision; it keeps the store error.
fn refused(error: flow_store_postgres::Error) -> Error {
    use flow_model::native_task::Rejection;
    match error {
        flow_store_postgres::Error::Rejected(Rejection::Conflict | Rejection::Invalid) => {
            Error::OrderedDeclarationRefused
        }
        other => other.into(),
    }
}

struct RemotePins<'a, B: Fn() -> OrderedCaptureBoundary<'a>> {
    id: &'a InvocationId,
    definition: &'a String,
    exact: &'a ExactCaptureRequest,
    boundary: &'a B,
}

/// Strict ordered delivery to the stock PostgreSQL destination. Repeat calls
/// for a settled or held delivery return earlier, without destination I/O.
#[allow(clippy::too_many_arguments)]
fn deliver_remote<'a, B: Fn() -> OrderedCaptureBoundary<'a>>(
    root: &Path,
    endpoint: &SocketEndpoint,
    deployment: &Deployment,
    landing: &Landing,
    scope: &ConsumptionScope,
    writes: &WriteSet,
    request: &CaptureSelectionRequest<'_>,
    operation_key: &str,
    pins: &RemotePins<'a, B>,
    status: impl Fn() -> Result<Option<OrderedConsumptionStatus>>,
) -> Result<u8> {
    let writer_endpoint = remote_postgres::Endpoint::from_env(remote_postgres::WRITER_DSN)?;
    // An absent or invalid lookup role means no reattachment during dispatch:
    // an ambiguous reply then stays unconfirmed and is later held.
    let lookup = remote_postgres::Lookup::new(
        remote_postgres::Endpoint::from_env(remote_postgres::LOOKUP_DSN).ok(),
        scope,
        writes,
    );
    let mut destination = remote_postgres::Destination::new(writer_endpoint, lookup);
    let cas = LocalArtifacts::open(&root.join("cas"), &deployment.namespace)
        .map_err(|_| Error::Artifact)?;
    let mut writer = PostgresTasks::attach(endpoint.connect(false)?, deployment.clone())?;
    let worker = writer.register_worker("local-ordered-stock-postgres-destination")?;
    let result = dispatch_ordered_local_landing(
        &mut writer,
        &mut destination,
        scope,
        Dispatch {
            id: pins.id,
            worker: &worker,
            lease_ms: LEASE_MS,
            request,
            operation: operation_key,
            writes,
        },
        &cas,
        Instant::now() + Duration::from_secs(5),
        |store, d, admission, intent| {
            store.submit_ordered_gated_consumption(
                pins.id.clone(),
                pins.definition.clone(),
                scope,
                pins.exact,
                (pins.boundary)(),
                writes,
            )?;
            store.reserve_ordered_gated_consumption(d.id, d.worker, d.lease_ms, admission, intent)
        },
    )
    .map_err(|_| Error::InboxUnconfirmed)?;
    match result {
        DispatchResult::Accepted(receipt) => report(
            &landing.receipt,
            Some(OrderedConsumptionStatus::Accepted(*receipt)),
            "unconfirmed",
        ),
        DispatchResult::NotAdmitted => report(&landing.receipt, status()?, "not_admitted"),
        DispatchResult::Uncertain => report(&landing.receipt, status()?, "unconfirmed"),
    }
}

fn valid_incarnation(value: &str) -> bool {
    value.len() == 32 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn report(
    capture: &Receipt,
    settled: Option<OrderedConsumptionStatus>,
    pending: &str,
) -> Result<u8> {
    let mut report = json!({"version": 1, "status": pending, "capture_receipt": capture});
    match settled {
        Some(OrderedConsumptionStatus::Accepted(receipt)) => {
            report["status"] = json!("accepted");
            report["receipt"] = json!(receipt);
        }
        Some(OrderedConsumptionStatus::Held { fence, hold }) => {
            report["status"] = json!("held");
            report["fence"] = json!(fence);
            report["hold_generation"] = json!(hold.summary.generation);
        }
        None => (),
    }
    write_response(&report)?;
    Ok(0)
}

#[cfg(test)]
mod refusal_tests {
    use super::*;

    #[test]
    fn only_definite_ordered_refusals_get_precise_codes() {
        use flow_store_postgres::Error as Store;
        let refused = OrderRefusal::PredecessorMissing;
        for error in [
            DispatchError::Preflight(Store::OrderRefused(refused)),
            DispatchError::Claim(Store::OrderRefused(refused)),
        ] {
            assert!(matches!(
                definite_refusal(error),
                Error::OrderRefused(found) if found == refused
            ));
        }
        assert!(matches!(
            definite_refusal(DispatchError::Preflight(Store::Selection(
                flow_model::Error("INVALID_CAPTURE_SELECTION")
            ))),
            Error::OrderRefused(OrderRefusal::SelectionMismatch)
        ));
        let rejected = || Store::Rejected(flow_model::native_task::Rejection::Conflict);
        for error in [
            DispatchError::Preflight(rejected()),
            DispatchError::Claim(rejected()),
        ] {
            assert!(matches!(
                definite_refusal(error),
                Error::OrderedDeclarationRefused
            ));
        }
        // A stale registration or inactive deployment is a definite claim
        // refusal, not an ordering decision.
        for rejection in [
            flow_model::native_task::Rejection::Stale,
            flow_model::native_task::Rejection::Inactive,
        ] {
            assert!(matches!(
                definite_refusal(DispatchError::Claim(Store::Rejected(rejection))),
                Error::PlacementRegistrationStale
            ));
        }
        // After a grant, or without a domain refusal, the outcome stays
        // unconfirmed, even if the store reports an order refusal.
        for error in [
            DispatchError::Claim(Store::Invariant),
            DispatchError::Claim(Store::Selection(flow_model::Error("X"))),
            DispatchError::Authorization(Store::OrderRefused(refused)),
            DispatchError::Provenance(Store::OrderRefused(refused)),
            DispatchError::Authorization(rejected()),
            DispatchError::Acceptance {
                commit: "commit".into(),
                source: Store::OrderRefused(refused),
            },
            DispatchError::InputsUnavailable,
        ] {
            assert!(matches!(definite_refusal(error), Error::InboxUnconfirmed));
        }
    }
}
