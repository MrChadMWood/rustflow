//! Consumers (CAP-02 of `docs/architecture/capture-consumption.md`): a
//! task port that reads the versions of an asset its consumer has not
//! consumed yet, and the confirmation its success writes.
//!
//! - **Selection** happens at an invocation's first admission, in guard
//!   8: the oldest pending versions (by `(accepted_at_ms, commit_id,
//!   partition_key)`), at most the port's `limit`, each written as an
//!   `admitted` application owned by the invocation. Every later dispatch
//!   of the invocation (a retry, a deferral's re-entry, a recovery)
//!   receives exactly those versions with the same operation identity.
//!   An `arrival` consumer admits one invocation at a time: another
//!   invocation's admitted versions make a candidate wait. An empty
//!   selection skips the invocation (`nothing_pending`) unless the port
//!   allows it.
//! - **Completion**: an accepted success confirms the versions (all, or
//!   the first `count` the body confirmed, the rest `void` and pending
//!   again) and its order units carry the `consumed` fact. A terminal
//!   outcome without success voids them. A slot the body returned
//!   `UNCHANGED` is recorded as nothing: no materialization.
//! - **Operator commands** (`rflow consumers ...`): `reprocess` raises the
//!   generation (every version is pending again); `skip` records the
//!   oldest pending versions `skipped` (`operator`), the only way a
//!   pending version stops being kept.
//!
//! Once-only targets and holds of consumer tasks (CAP-04): `target_scopes`,
//! `reconciliation` and the resolution endings in `follow`.

use crate::assets::TaskAssets;
use crate::decide::{AssetInput, Settlement, Verdict, Wait};
use crate::partition::ports::{ConsumerPort, TaskPorts};
use crate::plan::{Diagnostic, PlanSpec, TaskSpec};
use flow_model::native_lifecycle::Consumption;
use flow_model::native_task::{InvocationId, valid_key};
use flow_store_api::consumers::*;
use flow_store_api::partitions::AssetInputState;
use flow_store_api::*;
use std::collections::BTreeMap;

pub const INVALID_CONSUMER: &str = "INVALID_CONSUMER";
/// `failure` of an invocation skipped at its first admission because its
/// consumer ports had nothing pending. User code did not run.
pub const FAILURE_NOTHING_PENDING: &str = "nothing_pending";
/// `rflow consumers` refusals.
pub const CONSUMER_NOT_FOUND: &str = "CONSUMER_NOT_FOUND";
pub const CONSUMER_BUSY: &str = "CONSUMER_BUSY";

/// A consumer port's policy with every default filled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Policy {
    pub name: String,
    pub parameter: String,
    pub asset: String,
    pub limit: i64,
    pub versions: ConsumerVersions,
    pub order: ConsumerOrder,
    pub start_ms: Option<i64>,
    pub allow_empty: bool,
}

/// `YYYY-MM-DD` (its UTC midnight) or `YYYY-MM-DDTHH:MM:SSZ`.
fn start_ms(text: &str) -> Option<i64> {
    crate::automation::backfill::parse_instant(text)
}

/// The default consumer name: `FLOW.TASK.PARAMETER`, or `TASK.PARAMETER`
/// in a run of no registered flow.
pub fn default_name(flow: Option<&str>, task: &str, parameter: &str) -> String {
    match flow {
        Some(flow) => format!("{flow}.{task}.{parameter}"),
        None => format!("{task}.{parameter}"),
    }
}

impl Policy {
    pub fn of(port: &ConsumerPort, flow: Option<&str>, task: &str) -> Result<Self, String> {
        let versions = match port.versions.as_deref() {
            None => ConsumerVersions::Latest,
            Some(text) => ConsumerVersions::parse(text)
                .ok_or_else(|| format!("versions is latest or all, not {text:?}"))?,
        };
        let order = match port.order.as_deref() {
            None => ConsumerOrder::Arrival,
            Some(text) => ConsumerOrder::parse(text)
                .ok_or_else(|| format!("order is arrival or independent, not {text:?}"))?,
        };
        let limit = port.limit.unwrap_or(DEFAULT_LIMIT);
        if !(1..=MAX_LIMIT).contains(&limit) {
            return Err(format!("limit is 1 to {MAX_LIMIT}, not {limit}"));
        }
        let start_ms = match &port.start {
            None => None,
            Some(text) => Some(start_ms(text).ok_or_else(|| {
                format!(
                    "start is a UTC date YYYY-MM-DD or instant YYYY-MM-DDTHH:MM:SSZ, not {text:?}"
                )
            })?),
        };
        let name = port
            .consumer
            .clone()
            .unwrap_or_else(|| default_name(flow, task, &port.parameter));
        if !valid_key(&name) {
            return Err(format!("{name:?} is not a valid consumer name"));
        }
        Ok(Self {
            name,
            parameter: port.parameter.clone(),
            asset: port.asset.clone(),
            limit,
            versions,
            order,
            start_ms,
            allow_empty: port.allow_empty,
        })
    }

    /// The row a first admission or an apply writes, or the stored row
    /// with this policy.
    fn row(&self, task: &str, stored: Option<&ConsumerRow>, now_ms: i64) -> ConsumerRow {
        let base = stored.cloned().unwrap_or(ConsumerRow {
            name: self.name.clone(),
            asset: self.asset.clone(),
            task: task.to_owned(),
            parameter: self.parameter.clone(),
            generation: 1,
            versions: self.versions,
            order: self.order,
            start_ms: self.start_ms,
            limit: self.limit,
            allow_empty: self.allow_empty,
            sequence: 0,
            revision: 0,
            created_at_ms: now_ms,
            changed_at_ms: now_ms,
        });
        ConsumerRow {
            versions: self.versions,
            order: self.order,
            start_ms: self.start_ms,
            limit: self.limit,
            allow_empty: self.allow_empty,
            ..base
        }
    }

    fn differs(&self, stored: &ConsumerRow) -> bool {
        stored.versions != self.versions
            || stored.order != self.order
            || stored.start_ms != self.start_ms
            || stored.limit != self.limit
            || stored.allow_empty != self.allow_empty
    }
}

/// The pure checks of a task's consumer ports.
pub fn validate(spec: &TaskSpec, ports: &TaskPorts, produced: &[&str]) -> Vec<Diagnostic> {
    let task = Some(spec.task.clone());
    let found = |message: String| Diagnostic {
        code: INVALID_CONSUMER,
        task: task.clone(),
        message,
    };
    let mut out = Vec::new();
    if ports.consumes.len() > flow_model::native_lifecycle::MAX_CONSUMER_PORTS {
        out.push(found(format!(
            "at most {} consumer ports",
            flow_model::native_lifecycle::MAX_CONSUMER_PORTS
        )));
    }
    if ports
        .consumes
        .windows(2)
        .any(|pair| pair[0].parameter >= pair[1].parameter)
    {
        out.push(found(
            "consumer ports are unique and ascending by parameter".into(),
        ));
    }
    for port in &ports.consumes {
        if !valid_key(&port.parameter) || !crate::structure::valid_asset_key(&port.asset) {
            out.push(found(format!(
                "consumer port {:?} of asset {:?} is not a valid parameter and asset key",
                port.parameter, port.asset
            )));
        }
        if ports
            .inputs
            .iter()
            .any(|input| input.parameter == port.parameter)
            || spec
                .after
                .iter()
                .any(|edge| edge.parameter.as_deref() == Some(port.parameter.as_str()))
        {
            out.push(found(format!(
                "parameter {} is a consumer port and another input",
                port.parameter
            )));
        }
        if produced.contains(&port.asset.as_str()) {
            out.push(found(format!(
                "task consumes {}, which it materializes itself",
                port.asset
            )));
        }
        // The name is checked with a placeholder flow: the default is
        // valid whenever the parameter is.
        if let Err(why) = Policy::of(port, Some("flow"), &spec.task) {
            out.push(found(format!("consumer port {}: {why}", port.parameter)));
        }
    }
    out
}

/// The consumer ports of a stored invocation, ascending by parameter.
/// The completion a consumption result reconciles (CAP-04): the held
/// dispatch of consumer task `row`, fenced `fence`, applied what it was
/// given and the target's own receipt (`receipt`, with `changed_rows`
/// when known) records it. Every consumer port is confirmed whole with
/// that receipt and every plain output slot is left unchanged: the
/// engine retains no value, the target holds the work. Its commit is
/// derived from the fence and the result, so the identical
/// reconciliation replays and a different one conflicts. `Err` names why
/// the task cannot be reconciled this way.
pub fn reconciliation(
    fence: flow_model::native_task::Fence,
    row: &InvocationRow,
    receipt: &str,
    changed_rows: Option<i64>,
) -> Result<crate::envelope::Envelope, &'static str> {
    let ports = ports_of(row);
    if ports.is_empty() {
        return Err("the held task reads no consumer port; reconcile it with its retained result");
    }
    if receipt.trim().is_empty()
        || receipt.len() > flow_model::native_lifecycle::MAX_RECEIPT_BYTES
        || receipt.contains(['\n', '\r'])
    {
        return Err("the receipt must be one line of 1 to 512 bytes");
    }
    if changed_rows.is_some_and(|rows| rows < 0) {
        return Err("changed rows must not be negative");
    }
    let slots: Vec<crate::plan::SlotContract> = serde_json::from_str(&row.output_slots)
        .map_err(|_| "the held task's stored output slots do not parse")?;
    if slots.iter().any(|slot| slot.keyed) {
        return Err(
            "the held task records partitioned outputs; reconcile it with its retained result",
        );
    }
    let mut parameters: Vec<String> = ports.into_iter().map(|port| port.parameter).collect();
    parameters.sort();
    parameters.dedup();
    let consumption = Consumption {
        ports: parameters
            .into_iter()
            .map(|parameter| flow_model::native_lifecycle::PortConsumption {
                parameter,
                count: None,
                changed_rows,
                receipt: Some(receipt.to_owned()),
            })
            .collect(),
        unchanged: slots.into_iter().map(|slot| slot.slot).collect(),
    };
    let fence_text = serde_json::to_string(&fence).map_err(|_| "the fence does not encode")?;
    let commit = flow_model::identity::blob_digest(
        format!(
            "rustflow/consumption-reconcile/v1\0{fence_text}\0{receipt}\0{}",
            changed_rows.map_or_else(String::new, |rows| rows.to_string())
        )
        .as_bytes(),
    );
    Ok(crate::envelope::Envelope {
        fence,
        commit,
        status: crate::envelope::Status::Succeeded,
        outputs: Vec::new(),
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: None,
        empty: Vec::new(),
        paced: Vec::new(),
        capture: None,
        consumption: Some(consumption),
        expanded: None,
    })
}

/// The target write scopes of `task` when it reads a consumer port
/// (CAP-04): the whole of each unpartitioned asset it records, so that
/// every writer of a target is serialized on it whatever versions each
/// was given. A partitioned output's slices are derived with the
/// recording's own scopes.
pub(crate) fn target_scopes(plan: &PlanSpec, task: &str) -> Vec<crate::plan::WriteScope> {
    let consumes = plan
        .partitions
        .ports
        .get(task)
        .is_some_and(|ports| !ports.consumes.is_empty());
    if !consumes {
        return Vec::new();
    }
    plan.assets
        .get(task)
        .map(|assets| {
            assets
                .outputs
                .keys()
                .filter(|asset| !plan.partitions.assets.contains_key(*asset))
                .map(|asset| crate::plan::WriteScope::asset(asset, None))
                .collect()
        })
        .unwrap_or_default()
}

pub fn ports_of(row: &InvocationRow) -> Vec<ConsumerPort> {
    if !row.assets.contains("\"consumes\"") {
        return Vec::new();
    }
    TaskAssets::parse(&row.assets)
        .and_then(|assets| assets.partitions)
        .map(|partitions| partitions.ports.consumes)
        .unwrap_or_default()
}

fn policies(run: &RunRow, row: &InvocationRow) -> Result<Vec<Policy>, StoreError> {
    let mut out = ports_of(row)
        .iter()
        .map(|port| Policy::of(port, run.flow.as_deref(), &row.id.task))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|why| StoreError::Corrupt(format!("stored consumer port: {why}")))?;
    // Consumer locks are taken in name order.
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

fn owner_task(run: &RunRow, task: &str) -> String {
    match &run.flow {
        Some(flow) => format!("{flow}.{task}"),
        None => task.to_owned(),
    }
}

/// Fill what guard 8 reads of the candidate's consumer ports. Takes each
/// consumer's lock without waiting (a contended one is a wait); writes a
/// consumer row the first selection needs, or its changed policy, so the
/// pending page reads the policy the port declares.
pub(crate) fn fill<T: Tx + ?Sized>(tx: &mut T, ctx: &mut ClaimContext) -> Result<(), StoreError> {
    let policies = policies(&ctx.run, &ctx.invocation)?;
    if policies.is_empty() {
        return Ok(());
    }
    let id = ctx.invocation.id.clone();
    let task = owner_task(&ctx.run, &id.task);
    let mut out = ConsumerContext::default();
    for policy in policies {
        if !tx.lock_consumer(&policy.name, false)? {
            ctx.consumers = ConsumerContext {
                ports: Vec::new(),
                contended: true,
            };
            return Ok(());
        }
        let stored = tx.load_consumer(&policy.name)?;
        if let Some(stored) = &stored
            && (stored.asset != policy.asset || stored.task != task)
        {
            return Err(StoreError::Conflict(format!(
                "rflow: consumer {} belongs to {} reading {}; a consumer port of another task \
                 or asset needs its own name",
                policy.name, stored.task, stored.asset
            )));
        }
        let consumer = match &stored {
            Some(stored) if !policy.differs(stored) => stored.clone(),
            _ => {
                let mut row = policy.row(&task, stored.as_ref(), ctx.now_ms);
                row.revision += 1;
                row.changed_at_ms = ctx.now_ms;
                tx.apply(vec![Mutation::Consumers(ConsumerMutation::PutConsumer {
                    expect_revision: stored.as_ref().map(|row| row.revision),
                    row: row.clone(),
                })])?;
                row
            }
        };
        let mut pinned = tx.load_applications(
            &consumer.name,
            consumer.generation,
            Some((&id.run, &id.task)),
            MAX_LIMIT as u32,
        )?;
        pinned.sort_by(|a, b| a.version().cmp(&b.version()));
        let holder = if pinned.is_empty() && consumer.order == ConsumerOrder::Arrival {
            tx.load_consumer_holders(&consumer.name, consumer.generation, &id.run, &id.task, 1)?
                .pop()
        } else {
            None
        };
        let pending = if pinned.is_empty() && holder.is_none() {
            tx.load_pending(&consumer.name, consumer.limit as u32)?
        } else {
            Vec::new()
        };
        out.ports.push(PortEvidence {
            parameter: policy.parameter,
            consumer,
            stored: stored.is_some(),
            pinned,
            holder,
            pending,
        });
    }
    out.ports.sort_by(|a, b| a.parameter.cmp(&b.parameter));
    ctx.consumers = out;
    Ok(())
}

/// The commits of every version guard 8 checks the availability of.
pub(crate) fn commits(ctx: &ClaimContext) -> impl Iterator<Item = String> + '_ {
    ctx.consumers.ports.iter().flat_map(|port| {
        port.pinned
            .iter()
            .map(|row| row.commit.clone())
            .chain(port.pending.iter().map(|row| row.commit.clone()))
    })
}

/// Guard 8 on consumer ports: a contended consumer, or one whose
/// arrival order another invocation holds, waits; an empty first
/// selection skips the invocation unless a port allows it.
pub(crate) fn guard(ctx: &ClaimContext) -> Option<Verdict> {
    let consumers = &ctx.consumers;
    if consumers.contended {
        return Some(Verdict::Wait(Wait::ScopeBusy));
    }
    if consumers.ports.is_empty() {
        return None;
    }
    for port in &consumers.ports {
        if let Some(holder) = &port.holder {
            return Some(Verdict::Wait(Wait::ConsumerHeld {
                consumer: port.consumer.name.clone(),
                run: holder.run.clone().unwrap_or_default(),
                task: holder.task.clone().unwrap_or_default(),
            }));
        }
    }
    let empty = consumers
        .ports
        .iter()
        .all(|port| port.pinned.is_empty() && port.pending.is_empty());
    if empty && !consumers.ports.iter().any(|port| port.consumer.allow_empty) {
        return Some(Verdict::Settle(Settlement::NothingPending));
    }
    None
}

/// One version delivered to a consumer port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    pub asset: String,
    /// `""` for the whole asset.
    pub key: String,
    pub commit: String,
    pub slot: String,
    pub accepted_at_ms: i64,
}

/// What one consumer port of an admission receives: its versions in
/// delivery order and the operation identity they share on every
/// dispatch of the invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    pub parameter: String,
    pub asset: String,
    pub consumer: String,
    pub generation: i64,
    pub sequence: i64,
    pub operation: String,
    pub versions: Vec<Version>,
}

/// The operation identity of one admission: the same bytes for the same
/// consumer generation, sequence and versions in every deployment of the
/// namespace, so a target can deduplicate a repeated write by it.
pub fn operation_id(
    namespace: &str,
    consumer: &str,
    generation: i64,
    sequence: i64,
    versions: &[(&str, &str, &str)],
) -> String {
    let mut identities: Vec<String> = versions
        .iter()
        .map(|(asset, key, commit)| format!("{asset}\0{key}\0{commit}"))
        .collect();
    identities.sort();
    let text = format!(
        "rflow/consumer-operation/v1\0{namespace}\0{consumer}\0{generation}\0{sequence}\0{}",
        identities.join("\0\0")
    );
    sha256_hex(text.as_bytes())
}

fn sha256_hex(bytes: &[u8]) -> String {
    flow_store_api::automation::sha256_hex(bytes)
}

/// What an admitted candidate's consumer ports add to the admission:
/// each version as a bound asset input of its parameter (so the worker
/// reads it as it reads any pinned slice), the deliveries, and the
/// application and consumer writes of a first selection.
pub(crate) fn admit(
    ctx: &ClaimContext,
    epoch: i64,
) -> (Vec<AssetInput>, Vec<Delivery>, Vec<Mutation>) {
    let (mut inputs, mut deliveries, mut mutations) = (Vec::new(), Vec::new(), Vec::new());
    let id = &ctx.invocation.id;
    for port in &ctx.consumers.ports {
        let consumer = &port.consumer;
        let delivery = if !port.pinned.is_empty() {
            let first = &port.pinned[0];
            Delivery {
                parameter: port.parameter.clone(),
                asset: consumer.asset.clone(),
                consumer: consumer.name.clone(),
                generation: consumer.generation,
                sequence: first.sequence.unwrap_or_default(),
                operation: first.operation.clone().unwrap_or_default(),
                versions: port
                    .pinned
                    .iter()
                    .map(|row| Version {
                        asset: row.asset.clone(),
                        key: row.partition.clone().unwrap_or_default(),
                        commit: row.commit.clone(),
                        slot: row.slot.clone(),
                        accepted_at_ms: row.version_at_ms,
                    })
                    .collect(),
            }
        } else {
            let sequence = consumer.sequence + 1;
            let versions: Vec<Version> = port
                .pending
                .iter()
                .map(|row| Version {
                    asset: row.asset.clone(),
                    key: row.partition.clone().unwrap_or_default(),
                    commit: row.commit.clone(),
                    slot: row.slot.clone(),
                    accepted_at_ms: row.accepted_at_ms,
                })
                .collect();
            let identities: Vec<(&str, &str, &str)> = versions
                .iter()
                .map(|v| (v.asset.as_str(), v.key.as_str(), v.commit.as_str()))
                .collect();
            let operation = operation_id(
                &ctx.deployment.namespace,
                &consumer.name,
                consumer.generation,
                sequence,
                &identities,
            );
            for version in &versions {
                mutations.push(Mutation::Consumers(ConsumerMutation::PutApplication {
                    expect_state: None,
                    row: ApplicationRow {
                        consumer: consumer.name.clone(),
                        generation: consumer.generation,
                        asset: version.asset.clone(),
                        partition: Some(version.key.clone()).filter(|key| !key.is_empty()),
                        commit: version.commit.clone(),
                        slot: version.slot.clone(),
                        version_at_ms: version.accepted_at_ms,
                        state: ApplicationState::Admitted,
                        reason: None,
                        run: Some(id.run.clone()),
                        task: Some(id.task.clone()),
                        epoch: Some(epoch),
                        operation: Some(operation.clone()),
                        sequence: Some(sequence),
                        admitted_at_ms: ctx.now_ms,
                        decided_at_ms: None,
                        confirmed_commit: None,
                        changed_rows: None,
                        receipt: None,
                    },
                }));
            }
            if !versions.is_empty() {
                mutations.push(Mutation::Consumers(ConsumerMutation::PutConsumer {
                    expect_revision: Some(consumer.revision),
                    row: ConsumerRow {
                        sequence,
                        revision: consumer.revision + 1,
                        changed_at_ms: ctx.now_ms,
                        ..consumer.clone()
                    },
                }));
            }
            Delivery {
                parameter: port.parameter.clone(),
                asset: consumer.asset.clone(),
                consumer: consumer.name.clone(),
                generation: consumer.generation,
                sequence,
                operation,
                versions,
            }
        };
        for version in &delivery.versions {
            inputs.push(AssetInput {
                parameter: delivery.parameter.clone(),
                asset: version.asset.clone(),
                key: version.key.clone(),
                window: None,
                state: AssetInputState::Bound,
                commit: Some(version.commit.clone()),
                slot: Some(version.slot.clone()),
                source_run: None,
            });
        }
        deliveries.push(delivery);
    }
    (inputs, deliveries, mutations)
}

/// How one invocation's transition ends its admitted applications.
enum Ending<'a> {
    Confirm {
        commit: &'a str,
    },
    Void(&'static str),
    /// Recorded `skipped`: never given to the consumer again in this
    /// generation, and the rows are the record of the gap.
    Skip(&'static str),
}

/// `reason` of the applications an `established_non_start` resolution
/// gives back: the held dispatch never started its body.
pub const VOID_NOT_STARTED: &str = "not_started";
/// `reason` of the applications of a once-only consumer whose held
/// dispatch was abandoned: whether the target applied them is unknown,
/// so they are recorded `skipped` instead of delivered again.
pub const SKIP_ABANDONED: &str = "abandoned";

fn ending(state: InvocationState) -> Option<Ending<'static>> {
    match state {
        InvocationState::Failed => Some(Ending::Void("failed")),
        InvocationState::Cancelled => Some(Ending::Void("cancelled")),
        InvocationState::Skipped => Some(Ending::Void("skipped")),
        InvocationState::UpstreamFailed => Some(Ending::Void("upstream_failed")),
        _ => None,
    }
}

/// The resolution a transaction records on `id`'s hold, if any.
fn resolution<'a>(mutations: &'a [Mutation], id: &InvocationId) -> Option<&'a ResolutionRow> {
    mutations.iter().find_map(|mutation| match mutation {
        Mutation::InsertResolution(record) if record.run == id.run && record.task == id.task => {
            Some(record)
        }
        _ => None,
    })
}

/// What one accepted success reported of its consumer ports: the
/// invocation and its `Consumption` (a body's, or a reconciled one).
pub(crate) type Reported<'a> = (&'a InvocationId, &'a Consumption);

/// The application writes of a transaction's invocation transitions: an
/// accepted success confirms what the invocation was given (a prefix
/// when the body confirmed fewer; the rest `void`), a terminal outcome
/// without success voids it, and any other transition (a retry wait, a
/// deferral, a hold, a recovery) keeps it for the next dispatch. A hold's
/// resolution decides for itself (CAP-04): `established_non_start` gives
/// the versions back (`void`, `not_started`), `abandon` of a once-only
/// consumer records them `skipped` (`abandoned`), and `authorise_repeat`
/// and `release_exclusion` keep them admitted to the held invocation.
/// `known` is the invocation the transaction is about, when the caller
/// has it: one without consumer ports reads nothing. `reported` is what
/// accepted successes reported, by invocation.
pub(crate) fn follow<T: Tx + ?Sized>(
    tx: &mut T,
    mutations: &[Mutation],
    known: Option<&InvocationRow>,
    reported: &[Reported<'_>],
    now_ms: i64,
) -> Result<Vec<Mutation>, StoreError> {
    let mut endings: BTreeMap<(String, String), Ending> = BTreeMap::new();
    for mutation in mutations {
        let Mutation::UpdateInvocation { id, set, .. } = mutation else {
            continue;
        };
        if known.is_some_and(|row| row.id == *id && ports_of(row).is_empty()) {
            continue;
        }
        let resolved = resolution(mutations, id).map(|record| record.action);
        let end = if resolved == Some(ResolutionAction::EstablishedNonStart) {
            Some(Ending::Void(VOID_NOT_STARTED))
        } else if resolved == Some(ResolutionAction::Abandon) && once(tx, known, id)? {
            Some(Ending::Skip(SKIP_ABANDONED))
        } else if set.state == InvocationState::Succeeded {
            mutations.iter().find_map(|mutation| match mutation {
                Mutation::InsertAcceptance(accepted)
                    if accepted.invocation == *id
                        && accepted.status == flow_model::native_task::OutcomeStatus::Succeeded =>
                {
                    Some(Ending::Confirm {
                        commit: &accepted.commit,
                    })
                }
                _ => None,
            })
        } else {
            ending(set.state)
        };
        if let Some(end) = end {
            endings.insert((id.run.clone(), id.task.clone()), end);
        }
    }
    if endings.is_empty() {
        return Ok(Vec::new());
    }
    let mut runs: Vec<&str> = endings.keys().map(|(run, _)| run.as_str()).collect();
    runs.dedup();
    let mut owned: Vec<ApplicationRow> = Vec::new();
    for run in runs {
        let task = {
            let mut tasks = endings.keys().filter(|(of, _)| of == run);
            match (tasks.next(), tasks.next()) {
                (Some((_, only)), None) => Some(only.clone()),
                _ => None,
            }
        };
        owned.extend(tx.load_owned_applications(run, task.as_deref())?);
    }
    let mut out = Vec::new();
    // By invocation and consumer, in delivery order.
    let mut groups: BTreeMap<(String, String, String), Vec<ApplicationRow>> = BTreeMap::new();
    for row in owned {
        let (Some(run), Some(task)) = (row.run.clone(), row.task.clone()) else {
            continue;
        };
        groups
            .entry((run, task, row.consumer.clone()))
            .or_default()
            .push(row);
    }
    for ((run, task, consumer), mut rows) in groups {
        let Some(end) = endings.get(&(run.clone(), task.clone())) else {
            continue;
        };
        rows.sort_by(|a, b| a.version().cmp(&b.version()));
        let parameter = consumer_parameter(tx, &consumer)?;
        let confirmed = reported
            .iter()
            .find(|(id, _)| id.run == run && id.task == task)
            .and_then(|(_, consumption)| {
                consumption
                    .ports
                    .iter()
                    .find(|port| Some(&port.parameter) == parameter.as_ref())
            });
        let count = match (end, confirmed) {
            (Ending::Confirm { .. }, Some(port)) => {
                port.count.map_or(rows.len(), |count| count as usize)
            }
            (Ending::Confirm { .. }, None) => rows.len(),
            (Ending::Void(_) | Ending::Skip(_), _) => 0,
        };
        for (at, row) in rows.into_iter().enumerate() {
            let set = match end {
                Ending::Confirm { commit } if at < count => ApplicationRow {
                    state: ApplicationState::Confirmed,
                    reason: None,
                    decided_at_ms: Some(now_ms),
                    confirmed_commit: Some((*commit).to_owned()),
                    changed_rows: confirmed.and_then(|port| port.changed_rows),
                    receipt: confirmed.and_then(|port| port.receipt.clone()),
                    ..row
                },
                Ending::Confirm { .. } => ApplicationRow {
                    state: ApplicationState::Void,
                    reason: Some("unconfirmed".into()),
                    decided_at_ms: Some(now_ms),
                    ..row
                },
                Ending::Void(reason) => ApplicationRow {
                    state: ApplicationState::Void,
                    reason: Some((*reason).into()),
                    decided_at_ms: Some(now_ms),
                    ..row
                },
                Ending::Skip(reason) => ApplicationRow {
                    state: ApplicationState::Skipped,
                    reason: Some((*reason).into()),
                    decided_at_ms: Some(now_ms),
                    ..row
                },
            };
            out.push(Mutation::Consumers(ConsumerMutation::PutApplication {
                expect_state: Some(ApplicationState::Admitted),
                row: set,
            }));
        }
    }
    Ok(out)
}

/// Whether the invocation `id` is once-only: from `known` when it is that
/// invocation, else read.
fn once<T: Tx + ?Sized>(
    tx: &mut T,
    known: Option<&InvocationRow>,
    id: &InvocationId,
) -> Result<bool, StoreError> {
    if let Some(row) = known.filter(|row| row.id == *id) {
        return Ok(row.once);
    }
    Ok(tx
        .load_settle_context(id)?
        .invocation
        .is_some_and(|row| row.once))
}

fn consumer_parameter<T: Tx + ?Sized>(
    tx: &mut T,
    consumer: &str,
) -> Result<Option<String>, StoreError> {
    Ok(tx.load_consumer(consumer)?.map(|row| row.parameter))
}

/// Whether a transaction's writes confirm a version for `commit`: the
/// `consumed` fact of its order units.
pub(crate) fn confirms(mutations: &[Mutation], commit: &str) -> bool {
    mutations.iter().any(|mutation| {
        matches!(
            mutation,
            Mutation::Consumers(ConsumerMutation::PutApplication { row, .. })
                if row.state == ApplicationState::Confirmed
                    && row.confirmed_commit.as_deref() == Some(commit)
        )
    })
}

/// The consumer rows a project apply writes for `flow`'s plan: every
/// consumer port's consumer, so its versions are kept from the apply on,
/// before any of its runs.
pub(crate) fn register<T: Tx + ?Sized>(
    tx: &mut T,
    plan: &PlanSpec,
    flow: &str,
    now_ms: i64,
) -> Result<Vec<Mutation>, StoreError> {
    let mut out = Vec::new();
    for (task, ports) in &plan.partitions.ports {
        for port in &ports.consumes {
            let Ok(policy) = Policy::of(port, Some(flow), task) else {
                continue;
            };
            let owner = format!("{flow}.{task}");
            let stored = tx.load_consumer(&policy.name)?;
            match &stored {
                Some(stored) if stored.asset != policy.asset || stored.task != owner => {
                    return Err(StoreError::Conflict(format!(
                        "rflow: consumer {} belongs to {} reading {}; a consumer port of \
                         another task or asset needs its own name",
                        policy.name, stored.task, stored.asset
                    )));
                }
                Some(stored) if !policy.differs(stored) => continue,
                _ => {}
            }
            let mut row = policy.row(&owner, stored.as_ref(), now_ms);
            row.revision += 1;
            row.changed_at_ms = now_ms;
            out.push(Mutation::Consumers(ConsumerMutation::PutConsumer {
                expect_revision: stored.as_ref().map(|row| row.revision),
                row,
            }));
        }
    }
    Ok(out)
}

/// One consumer as `rflow consumers list` and `show` report it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerStatus {
    pub row: ConsumerRow,
    pub counts: ConsumerCounts,
}

/// The result of `rflow consumers skip`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skipped {
    pub consumer: String,
    pub generation: i64,
    pub versions: Vec<ApplicationRow>,
    /// Versions still pending after the skip.
    pub pending: i64,
}

fn refusal(code: &'static str, message: impl Into<String>) -> crate::Error {
    crate::project::refusal(code, message)
}

impl<S: Store> crate::Engine<S> {
    /// Every consumer, ascending by name, with its counts.
    pub fn consumers(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> crate::Result<Vec<ConsumerStatus>> {
        let mut tx = self.store.begin(Intent::Read)?;
        let rows = tx.load_consumers(after, limit.clamp(1, 1000))?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let counts = tx.load_consumer_counts(&row.name)?;
            out.push(ConsumerStatus { row, counts });
        }
        Ok(out)
    }

    /// One consumer with its counts and its newest applications.
    pub fn consumer(
        &mut self,
        name: &str,
        limit: u32,
    ) -> crate::Result<(ConsumerStatus, Vec<ApplicationRow>)> {
        let mut tx = self.store.begin(Intent::Read)?;
        let row = tx.load_consumer(name)?.ok_or_else(|| not_found(name))?;
        let counts = tx.load_consumer_counts(name)?;
        let applications =
            tx.load_applications(name, row.generation, None, limit.clamp(1, 1000))?;
        Ok((ConsumerStatus { row, counts }, applications))
    }

    /// The oldest versions pending for a consumer.
    pub fn consumer_pending(&mut self, name: &str, limit: u32) -> crate::Result<Vec<Pending>> {
        let mut tx = self.store.begin(Intent::Read)?;
        if tx.load_consumer(name)?.is_none() {
            return Err(not_found(name));
        }
        Ok(tx.load_pending(name, limit.clamp(1, 1000))?)
    }

    /// Start a consumer's next generation: every version of its asset is
    /// pending again (rebuilds through the consumer). Refused while a
    /// dispatch holds admitted versions.
    pub fn reprocess_consumer(&mut self, name: &str) -> crate::Result<ConsumerRow> {
        let mut tx = self.store.begin(Intent::Write)?;
        let (_, now_ms) = tx.load_deployment()?;
        tx.lock_consumer(name, true)?;
        let row = tx.load_consumer(name)?.ok_or_else(|| not_found(name))?;
        if let Some(holder) = tx
            .load_consumer_holders(name, row.generation, "", "", 1)?
            .pop()
        {
            return Err(busy(name, &holder));
        }
        let next = ConsumerRow {
            generation: row.generation + 1,
            sequence: 0,
            revision: row.revision + 1,
            changed_at_ms: now_ms,
            ..row.clone()
        };
        tx.apply(vec![Mutation::Consumers(ConsumerMutation::PutConsumer {
            expect_revision: Some(row.revision),
            row: next.clone(),
        })])?;
        crate::committed(tx)?;
        Ok(next)
    }

    /// Record the oldest `limit` pending versions of a consumer `skipped`
    /// (`operator`): they are not delivered and no longer kept for it.
    /// The rows are the record of the gap.
    pub fn skip_consumer(&mut self, name: &str, limit: u32) -> crate::Result<Skipped> {
        let mut tx = self.store.begin(Intent::Write)?;
        let (_, now_ms) = tx.load_deployment()?;
        tx.lock_consumer(name, true)?;
        let row = tx.load_consumer(name)?.ok_or_else(|| not_found(name))?;
        let pending = tx.load_pending(name, limit.clamp(1, MAX_LIMIT as u32))?;
        let versions: Vec<ApplicationRow> = pending
            .iter()
            .map(|m| ApplicationRow {
                consumer: row.name.clone(),
                generation: row.generation,
                asset: m.asset.clone(),
                partition: m.partition.clone(),
                commit: m.commit.clone(),
                slot: m.slot.clone(),
                version_at_ms: m.accepted_at_ms,
                state: ApplicationState::Skipped,
                reason: Some("operator".into()),
                run: None,
                task: None,
                epoch: None,
                operation: None,
                sequence: None,
                admitted_at_ms: now_ms,
                decided_at_ms: Some(now_ms),
                confirmed_commit: None,
                changed_rows: None,
                receipt: None,
            })
            .collect();
        tx.apply(
            versions
                .iter()
                .map(|row| {
                    Mutation::Consumers(ConsumerMutation::PutApplication {
                        expect_state: None,
                        row: row.clone(),
                    })
                })
                .collect(),
        )?;
        let left = tx.load_consumer_counts(name)?.pending;
        crate::committed(tx)?;
        Ok(Skipped {
            consumer: row.name,
            generation: row.generation,
            versions,
            pending: left,
        })
    }
}

fn not_found(name: &str) -> crate::Error {
    refusal(
        CONSUMER_NOT_FOUND,
        format!("rflow: no consumer {name} in this deployment"),
    )
}

fn busy(name: &str, holder: &ApplicationRow) -> crate::Error {
    refusal(
        CONSUMER_BUSY,
        format!(
            "rflow: consumer {name} has versions admitted to task {} of run {}; \
             wait for it to finish or cancel it first",
            holder.task.as_deref().unwrap_or_default(),
            holder.run.as_deref().unwrap_or_default()
        ),
    )
}

/// What a project plan shows of one flow's consumers and sources (CAP-03):
/// each declared consumer and source, `added` (no row yet) or `kept`,
/// and each stored one the flow no longer declares, `removed`, with the
/// consumer's pending count and the source's revision. A removed
/// consumer's pending versions stay kept (retention reason `unconsumed`)
/// until `rflow consumers skip`; the plan warns of them.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct CaptureChanges {
    pub consumers: Vec<serde_json::Value>,
    pub sources: Vec<serde_json::Value>,
    pub warnings: Vec<serde_json::Value>,
}

/// Every stored consumer and source, read once per plan.
pub(crate) fn stored_capture<T: Tx + ?Sized>(
    tx: &mut T,
) -> Result<(Vec<ConsumerRow>, Vec<flow_store_api::sources::SourceRow>), StoreError> {
    let mut consumers = Vec::new();
    loop {
        let after = consumers.last().map(|row: &ConsumerRow| row.name.clone());
        let page = tx.load_consumers(after.as_deref(), 1000)?;
        let full = page.len() == 1000;
        consumers.extend(page);
        if !full {
            break;
        }
    }
    let mut sources = Vec::new();
    loop {
        let after = sources
            .last()
            .map(|row: &flow_store_api::sources::SourceRow| row.name.clone());
        let page = tx.load_sources(after.as_deref(), 1000)?;
        let full = page.len() == 1000;
        sources.extend(page);
        if !full {
            break;
        }
    }
    Ok((consumers, sources))
}

/// The flow of a stored consumer's owning `FLOW.TASK`.
fn owner_flow(task: &str) -> Option<&str> {
    task.rsplit_once('.').map(|(flow, _)| flow)
}

/// [`CaptureChanges`] of `flow`, declared by `plan` (`None`: the plan
/// retires the flow, so every stored one is removed).
pub(crate) fn capture_changes<T: Tx + ?Sized>(
    tx: &mut T,
    flow: &str,
    plan: Option<&PlanSpec>,
    stored: &(Vec<ConsumerRow>, Vec<flow_store_api::sources::SourceRow>),
) -> Result<CaptureChanges, StoreError> {
    use serde_json::json;
    let (consumers, sources) = stored;
    let mut out = CaptureChanges::default();
    let mut declared = std::collections::BTreeSet::new();
    if let Some(plan) = plan {
        for (task, ports) in &plan.partitions.ports {
            for port in &ports.consumes {
                let Ok(policy) = Policy::of(port, Some(flow), task) else {
                    continue;
                };
                let row = consumers.iter().find(|row| row.name == policy.name);
                let pending = match row {
                    Some(_) => tx.load_consumer_counts(&policy.name)?.pending,
                    None => 0,
                };
                out.consumers.push(json!({
                    "name": policy.name,
                    "asset": policy.asset,
                    "task": task,
                    "change": if row.is_some() { "kept" } else { "added" },
                    "pending": pending,
                }));
                declared.insert(policy.name);
            }
        }
    }
    for row in consumers {
        if owner_flow(&row.task) != Some(flow) || declared.contains(&row.name) {
            continue;
        }
        let pending = tx.load_consumer_counts(&row.name)?.pending;
        out.consumers.push(json!({
            "name": row.name,
            "asset": row.asset,
            "task": row.task.rsplit_once('.').map_or("", |(_, task)| task),
            "change": "removed",
            "pending": pending,
        }));
        if pending > 0 {
            out.warnings.push(json!({
                "code": "CONSUMER_REMOVED",
                "flow": flow,
                "consumer": row.name,
                "pending": pending,
                "message": format!(
                    "rflow: consumer {} is no longer declared by flow {flow}; its {pending} \
                     pending versions stay kept until `rflow consumers skip {}` records them",
                    row.name, row.name
                ),
            }));
        }
    }
    let mut named = std::collections::BTreeSet::new();
    if let Some(plan) = plan {
        for (task, spec) in &plan.sources {
            let name = spec
                .name
                .clone()
                .unwrap_or_else(|| format!("{flow}.{task}"));
            let row = sources.iter().find(|row| row.name == name);
            out.sources.push(json!({
                "name": name,
                "task": task,
                "change": if row.is_some() { "kept" } else { "added" },
                "revision": row.map_or(0, |row| row.revision),
            }));
            named.insert(name);
        }
    }
    for row in sources {
        if row.flow.as_deref() != Some(flow) || named.contains(&row.name) {
            continue;
        }
        out.sources.push(json!({
            "name": row.name,
            "task": row.task,
            "change": "removed",
            "revision": row.revision,
        }));
    }
    Ok(out)
}
