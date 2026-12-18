//! Stock ordinary input maps. The invocation digest remains the binding authority.

use super::*;
use flow_model::{ordinary_object::CodecId, result_bundle::NamedReturnContract};
use local_preview::{MAX_PLAN_TASKS, NAMESPACE, OrdinaryInputBindings, RUN, input_bindings_digest};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

// Canonical bindings of every task at the plan ceiling with short names.
const MAX_BYTES: usize = 16 * 1024 * 1024;

pub(super) const SCHEMA: &str = "
ALTER TABLE deployment ADD COLUMN ordinary_input_bindings BLOB
    CHECK (ordinary_input_bindings IS NULL OR length(ordinary_input_bindings) BETWEEN 1 AND 16777216);
ALTER TABLE deployment ADD COLUMN ordinary_inputs_sealed INTEGER NOT NULL DEFAULT 0
    CHECK (ordinary_inputs_sealed = (ordinary_input_bindings IS NOT NULL));
CREATE TRIGGER ordinary_input_bindings_immutable
BEFORE UPDATE OF ordinary_input_bindings, ordinary_inputs_sealed ON deployment
WHEN OLD.ordinary_inputs_sealed = 1
BEGIN SELECT RAISE(ABORT, 'ordinary input bindings are immutable'); END;";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan<T> {
    revision: String,
    bindings: T,
}

/// The stock named graph marker and the exact pre-admission slot selection.
/// Codec descriptors remain owned by the producer's NamedReturnContract.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct StockNamed {
    revision: String,
    pub(super) producer: String,
    pub(super) consumers: BTreeMap<String, NamedBinding>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct NamedBinding {
    pub(super) parameter: String,
    pub(super) slot: String,
}

// Keep the original pair encoding, including field order. Older readers
// cannot mistake a fanout pin for an ordinary map or the original pair.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NamedPair {
    revision: String,
    producer: String,
    consumer: String,
    parameter: String,
    slot: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum NamedPlan {
    StockNamed(NamedPair),
    StockNamedFanout(StockNamed),
}

impl StockNamed {
    pub(super) fn supports_placement(&self, contract: &NamedReturnContract) -> bool {
        contract
            .slots()
            .values()
            .all(|codec| codec.id == CodecId::Json)
            && self
                .consumers
                .values()
                .map(|binding| &binding.slot)
                .collect::<BTreeSet<_>>()
                .len()
                == self.consumers.len()
    }

    pub(super) fn is_producer(&self, id: &InvocationId) -> bool {
        id.run == RUN && id.revision == self.revision && id.task == self.producer
    }

    pub(super) fn is_consumer(&self, id: &InvocationId) -> bool {
        id.run == RUN && id.revision == self.revision && self.consumers.contains_key(&id.task)
    }
    pub(super) fn new(
        producer: &InvocationId,
        dependencies: &[(&Invocation, &LocalNamedInput)],
    ) -> Result<Self> {
        let mut consumers = BTreeMap::new();
        require((1..=2).contains(&dependencies.len()))?;
        for (consumer, input) in dependencies {
            require(
                consumer.id.run == producer.run
                    && consumer.id.revision == producer.revision
                    && input.producer() == producer,
            )?;
            let binding = NamedBinding {
                parameter: input.parameter().into(),
                slot: input.slot().into(),
            };
            require(
                consumers
                    .insert(consumer.id.task.clone(), binding)
                    .is_none(),
            )?;
        }
        Ok(Self {
            revision: producer.revision.clone(),
            producer: producer.task.clone(),
            consumers,
        })
    }

    pub(super) fn matches_consumer(&self, id: &InvocationId, input: &LocalNamedInput) -> bool {
        id.run == RUN
            && id.revision == self.revision
            && self.is_producer(input.producer())
            && self.consumers.get(&id.task).is_some_and(|binding| {
                binding.parameter == input.parameter() && binding.slot == input.slot()
            })
    }

    pub(super) fn pin(self, tx: &Connection) -> Result<()> {
        let plan = if self.consumers.len() == 1 {
            let (consumer, NamedBinding { parameter, slot }) = self
                .consumers
                .into_iter()
                .next()
                .ok_or(CommandError::Format)?;
            NamedPlan::StockNamed(NamedPair {
                revision: self.revision,
                producer: self.producer,
                consumer,
                parameter,
                slot,
            })
        } else {
            NamedPlan::StockNamedFanout(self)
        };
        // Install the stock marker before checking mixed-codec recognition.
        // A crossed plan rolls back alongside the invocations in this transaction.
        write(tx, &plan)?;
        require(read_named(tx)?.is_some())
    }

    fn validate(&self, tx: &Connection) -> Result<()> {
        let id = |task: &str| InvocationId {
            run: RUN.into(),
            revision: self.revision.clone(),
            task: task.into(),
        };
        let producer = id(&self.producer);
        require(producer.is_valid() && (1..=2).contains(&self.consumers.len()))?;
        let contract = named_returns::read_contract(tx, &producer)?.ok_or(CommandError::Format)?;
        let root = read_invocation(tx, &producer)?.ok_or(CommandError::Format)?;
        let placed = super::preview_placement::mode(tx)?.is_some();
        require(
            root.invocation.inputs == input_bindings_digest(&BTreeMap::new())?
                && root.invocation.loss_policy == LossPolicy::Hold
                && SqliteTaskStore::supports_stock_named_slots(contract.slots())
                && root.placement.is_some() == placed
                && (!placed || self.supports_placement(&contract))
                && !executable_origin::guarded(tx, &producer)?
                && tx.query_row(
                    "SELECT count(*) = ?1 FROM (SELECT 1 FROM invocation LIMIT 4)",
                    [(self.consumers.len() + 1) as i64],
                    |row| row.get(0),
                )?,
        )?;
        preview_retry::verify_pins(tx, &root.invocation, &[], None, root.placement.as_deref())?;
        for (name, binding) in &self.consumers {
            let consumer = id(name);
            require(
                consumer.is_valid()
                    && consumer != producer
                    && named_returns::read_contract(tx, &consumer)?.is_none()
                    && !executable_origin::guarded(tx, &consumer)?,
            )?;
            let follower = read_invocation(tx, &consumer)?.ok_or(CommandError::Format)?;
            let input = LocalNamedInput::new_stock(
                &binding.parameter,
                &producer,
                &contract,
                &binding.slot,
            )?;
            require(follower.placement.is_some() == placed)?;
            input.verify_pins(tx, &follower.invocation, follower.placement.as_deref())?;
            input.verify_accepted(tx, &consumer)?;
        }
        Ok(())
    }
}

pub(super) fn pin(
    tx: &Connection,
    revision: &str,
    bindings: Option<&OrdinaryInputBindings>,
) -> Result<()> {
    let Some(bindings) = bindings else {
        return Ok(());
    };
    validate(tx, revision, bindings)?;
    write(
        tx,
        &Plan {
            revision: revision.into(),
            bindings,
        },
    )
}

pub(super) fn write(tx: &Connection, plan: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec(plan).map_err(|_| CommandError::Format)?;
    require(bytes.len() <= MAX_BYTES)?;
    require(
        tx.execute(
            "UPDATE deployment SET ordinary_input_bindings = ?1, ordinary_inputs_sealed = 1
             WHERE singleton = 1 AND ordinary_inputs_sealed = 0",
            [&bytes],
        )? == 1,
    )
}

/// Read and validate the whole retained map from the same SQLite cut as its
/// invocations. A missing plan is allowed for other submission routes only.
pub(super) fn read_bytes(tx: &Connection) -> Result<Option<Vec<u8>>> {
    let version: i32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version != ORDINARY_FORMAT_VERSION {
        return Ok(None);
    }
    let (sealed, present, bytes): (bool, bool, Option<Vec<u8>>) = tx.query_row(
        "SELECT ordinary_inputs_sealed, ordinary_input_bindings IS NOT NULL,
                CASE WHEN length(ordinary_input_bindings) <= ?1 THEN ordinary_input_bindings END
         FROM deployment WHERE singleton = 1",
        [MAX_BYTES as i64],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    if sealed != present {
        return Err(CommandError::Format);
    }
    if !present {
        return Ok(None);
    }
    Ok(Some(bytes.ok_or(CommandError::Format)?))
}

pub(super) fn read_named(tx: &Connection) -> Result<Option<StockNamed>> {
    let Some(bytes) = read_bytes(tx)? else {
        return Ok(None);
    };
    named_from_bytes(tx, &bytes)
}

fn named_from_bytes(tx: &Connection, bytes: &[u8]) -> Result<Option<StockNamed>> {
    let plan = parse_named(bytes)?;
    if let Some(plan) = &plan {
        plan.validate(tx)?;
    }
    Ok(plan)
}

/// Read only the sealed stock marker for contract recognition. Full validation
/// resolves named contracts and cannot be used while reading one.
pub(super) fn pins_named_producer(tx: &Connection, id: &InvocationId) -> Result<bool> {
    let Some(bytes) = read_bytes(tx)? else {
        return Ok(false);
    };
    Ok(parse_named(&bytes)?.is_some_and(|plan| plan.is_producer(id)))
}

fn parse_named(bytes: &[u8]) -> Result<Option<StockNamed>> {
    let Ok(plan) = serde_json::from_slice::<NamedPlan>(bytes) else {
        return Ok(None);
    };
    if serde_json::to_vec(&plan).map_err(|_| CommandError::Format)? != bytes {
        return Err(CommandError::Format);
    }
    let plan = match plan {
        NamedPlan::StockNamed(NamedPair {
            revision,
            producer,
            consumer,
            parameter,
            slot,
        }) => StockNamed {
            revision,
            producer,
            consumers: BTreeMap::from([(consumer, NamedBinding { parameter, slot })]),
        },
        NamedPlan::StockNamedFanout(plan) => {
            require(plan.consumers.len() == 2)?;
            plan
        }
    };
    Ok(Some(plan))
}

pub(super) fn read(tx: &Connection) -> Result<Option<OrdinaryInputBindings>> {
    let Some(bytes) = read_bytes(tx)? else {
        return Ok(None);
    };
    if named_from_bytes(tx, &bytes)?.is_some() {
        return Ok(None);
    }
    let plan: Plan<OrdinaryInputBindings> =
        serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
    if serde_json::to_vec(&plan).map_err(|_| CommandError::Format)? != bytes {
        return Err(CommandError::Format);
    }
    validate(tx, &plan.revision, &plan.bindings)?;
    Ok(Some(plan.bindings))
}

fn validate(tx: &Connection, revision: &str, bindings: &OrdinaryInputBindings) -> Result<()> {
    require(
        !bindings.is_empty() && bindings.len() <= MAX_PLAN_TASKS as usize && valid_digest(revision),
    )?;
    if ordinary_deferral::placed_root(tx)?.is_none() || !predecessors::object_graph(tx)? {
        ordinary_deferral::refuse_present(tx)?;
    }
    let namespace: String =
        tx.query_row("SELECT namespace FROM deployment", [], |row| row.get(0))?;
    let eligible = match preview_placement::mode(tx)? {
        None => preview_retry::unconfigured_route(tx)?,
        Some((installed, _)) => {
            installed.graph_revision == revision
                && ordinary_object::read(tx)?.is_some_and(|plan| plan.supports_placement())
        }
    };
    require(
        namespace == NAMESPACE
            && eligible
            && !predecessors::control_graph(tx)?
            && !predecessors::deadline_graph(tx)?
            && !local_preview::loss_recovery_graph(tx)?
            && !named_returns::local_graph(tx)?,
    )?;
    // A derived once replacement reuses its original's bound inputs and is
    // checked against that original by `preview_once::validate_history`.
    let mut invocations = tx.prepare(
        "SELECT run, revision, task, inputs, predecessors FROM invocation
         WHERE run <> 'local-preview-repeat-v1' LIMIT ?1",
    )?;
    let mut rows = invocations.query([MAX_PLAN_TASKS + 1])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        let id = read_id(row)?;
        let digest: String = row.get(3)?;
        let predecessors: String = row.get(4)?;
        let predecessors: Vec<String> =
            serde_json::from_str(&predecessors).map_err(|_| CommandError::Format)?;
        let inputs = bindings.get(&id.task).ok_or(CommandError::Format)?;
        require(
            id.run == RUN
                && id.revision == revision
                && inputs.len() <= flow_model::native_task::MAX_PREDECESSORS
                && canonical_predecessors(&id, &predecessors).as_deref() == Some(&predecessors)
                && inputs.iter().all(|(name, upstream)| {
                    valid_key(name) && predecessors.binary_search(upstream).is_ok()
                })
                && input_bindings_digest(inputs)? == digest,
        )?;
        count += 1;
    }
    require(count == bindings.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_scratch::Scratch;
    use flow_model::{identity::blob_digest, preview_submission::PreviewSubmission};
    use std::collections::BTreeMap;

    #[test]
    fn ordinary_input_submission_rolls_back_a_crossed_map() {
        let scratch = Scratch::new("ordinary-input-bindings");
        let mut store =
            SqliteTaskStore::initialize(&scratch.path().join("native.sqlite"), NAMESPACE).unwrap();
        let revision = blob_digest(b"graph");
        let invocation = |task: &str, inputs: &BTreeMap<String, String>| Invocation {
            id: InvocationId {
                run: RUN.into(),
                revision: revision.clone(),
                task: task.into(),
            },
            definition: revision.clone(),
            inputs: input_bindings_digest(inputs).unwrap(),
            output_contract: local_preview::output_contract(),
            loss_policy: LossPolicy::Hold,
        };
        let mut inputs = OrdinaryInputBindings::from([
            ("raw".into(), BTreeMap::new()),
            (
                "sink".into(),
                BTreeMap::from([("value".into(), "raw".into())]),
            ),
        ]);
        let raw = invocation("raw", &inputs["raw"]);
        let sink = invocation("sink", &inputs["sink"]);
        let tasks = [
            PreviewSubmission {
                invocation: &raw,
                predecessors: &[],
                retry: None,
            },
            PreviewSubmission {
                invocation: &sink,
                predecessors: &["raw".into()],
                retry: None,
            },
        ];
        let submit = |store: &mut SqliteTaskStore, inputs: &OrdinaryInputBindings| {
            store.submit_local_preview_plan_with_inputs(
                &tasks,
                None,
                &[],
                &BTreeMap::new(),
                Some(inputs),
            )
        };
        let correct = inputs["sink"].clone();
        inputs.insert(
            "sink".into(),
            BTreeMap::from([("other".into(), "raw".into())]),
        );
        assert!(submit(&mut store, &inputs).is_err());
        assert!(
            SqliteTaskStore::read_local_preview(&store.conn)
                .unwrap()
                .1
                .is_empty()
        );
        assert_eq!(read(&store.conn).unwrap(), None);

        inputs.insert("sink".into(), correct);
        submit(&mut store, &inputs).unwrap();
        assert_eq!(read(&store.conn).unwrap().as_ref(), Some(&inputs));
        assert!(
            store
                .conn
                .execute("UPDATE deployment SET ordinary_input_bindings = NULL", [])
                .is_err()
        );
        store
            .verify_local_preview_plan_with_inputs(&tasks, &[], &BTreeMap::new(), Some(&inputs))
            .unwrap();
    }
}
