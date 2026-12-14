//! Native preparation only: one mapped sink and its exact scalar DATA roots.
//! No claim or acceptance exception for sliced preview outputs is enabled here.
use super::*;
use flow_model::{
    Limits,
    asset::{AssetKey, AssetPayload, DeploymentScope, PartitionCoordinate, PartitionSpace},
    calendar::{OffsetInterval, PinnedCalendar},
    identity::{blob_digest, canonical, content_id},
    partition::window::{LocalGrain, LocalWindow},
    protected_admission::{StableKey, WriteSet},
    release::AssetCoordinate,
    result_bundle::{AssetWriteScope, MaterializedOutputContract, ScopedOutputSlot},
};
use local_preview::{MAX_TASKS, NAMESPACE, RUN, input_bindings_digest, require_fresh};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

const PREFIX: &[u8] = br#"{"mapped_window_sink_v1":"#;
const LIMITS: Limits = Limits {
    bytes: 64 * 1024,
    depth: 16,
    nodes: 4096,
    integer_digits: 20,
};
const MAX_TZIF: usize = 16 * 1024;

/// Trusted mapped planner input. Input mapping is computed by the planner;
/// the store binds precisely these named edges and resolves the output day.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MappedWindowSink {
    pub graph_revision: String,
    pub window_pin: String,
    pub exact_input_pin: Option<String>,
    pub sink: String,
    pub inputs: BTreeMap<String, String>,
    pub asset: String,
    pub anchor_local_seconds: i64,
    pub day_start_local_seconds: i64,
    pub tzif_hex: String,
    pub horizon_start_utc: i64,
    pub horizon_end_utc: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Retained<T> {
    mapped_window_sink_v1: T,
}

/// Requested slot projection, not a receipt, coverage result, or dispatch grant.
#[derive(Debug, PartialEq, Serialize)]
pub struct MappedWindowSinkPin {
    pub invocation: InvocationId,
    pub inputs: BTreeMap<String, String>,
    pub coordinate: AssetCoordinate,
    pub slot: ScopedOutputSlot,
    pub calendar_contract_id: String,
    pub utc_intervals: Vec<OffsetInterval>,
    pub output_contract: String,
}

struct Prepared {
    pin: MappedWindowSinkPin,
    roots: Vec<Invocation>,
    sink: Invocation,
    predecessors: Vec<String>,
    contract: MaterializedOutputContract,
    writes: WriteSet,
}

fn invalid(_: flow_model::Error) -> CommandError {
    Rejection::Invalid.into()
}

fn tzif(hex: &str) -> Result<Vec<u8>> {
    require(hex.len() <= MAX_TZIF * 2 && hex.len().is_multiple_of(2))?;
    let nibble = |b| match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        _ => Err(CommandError::from(Rejection::Invalid)),
    };
    hex.as_bytes()
        .chunks_exact(2)
        .map(|pair| Ok(nibble(pair[0])? * 16 + nibble(pair[1])?))
        .collect()
}

impl MappedWindowSink {
    fn prepare(&self) -> Result<Prepared> {
        require(
            valid_digest(&self.graph_revision)
                && valid_digest(&self.window_pin)
                && self.exact_input_pin.as_deref().is_none_or(valid_digest)
                && valid_key(&self.sink)
                && self.inputs.len() < MAX_TASKS as usize
                && self.inputs.len() <= flow_model::native_task::MAX_PREDECESSORS
                && !self.inputs.is_empty()
                && self.inputs.keys().all(|name| valid_key(name))
                && self
                    .inputs
                    .values()
                    .all(|task| valid_key(task) && task != &self.sink)
                && local_preview::valid_preview_asset_key(&self.asset),
        )?;
        let producers: BTreeSet<_> = self.inputs.values().cloned().collect();
        require(self.inputs.len() == producers.len())?;
        let month = LocalWindow::containing(LocalGrain::Month, self.anchor_local_seconds, 0)
            .map_err(invalid)?;
        let day = LocalWindow::containing(LocalGrain::Day, self.day_start_local_seconds, 0)
            .map_err(invalid)?;
        require(
            month.start() == self.anchor_local_seconds
                && day.start() == self.day_start_local_seconds
                && day.start() >= month.start()
                && day.end() <= month.end(),
        )?;
        let mut budget = 128 * 1024usize;
        let mut charge = |units| {
            budget = budget
                .checked_sub(units)
                .ok_or(flow_model::Error("RESOURCE_LIMIT"))?;
            Ok(())
        };
        let calendar = PinnedCalendar::from_tzif_with_future_rules(
            &tzif(&self.tzif_hex)?,
            self.horizon_start_utc,
            self.horizon_end_utc,
            LIMITS,
            &mut charge,
        )
        .map_err(invalid)?;
        let utc_intervals = calendar
            .resolve_local_window_unique_boundaries(day, LIMITS, &mut charge)
            .map_err(invalid)?;

        let (namespace, path) = self.asset.split_once(':').ok_or(Rejection::Invalid)?;
        let asset = AssetKey::new(
            namespace,
            &path.split('/').map(str::to_owned).collect::<Vec<_>>(),
            LIMITS,
        )
        .map_err(invalid)?;
        let asset_id = content_id("asset_key", &json!(asset), LIMITS).map_err(invalid)?;
        let values: BTreeMap<String, _> = BTreeMap::from([
            (
                "calendar_digest".into(),
                json!({"tag": "text", "value": calendar.source_digest()}),
            ),
            (
                "day_start_local".into(),
                json!({"tag": "int", "decimal": day.start().to_string()}),
            ),
        ]);
        let space = AssetPayload::Partitions(PartitionSpace {
            axes: values.keys().cloned().collect(),
            members: vec![values.clone()],
            axis_definitions: BTreeMap::new(),
        })
        .record(LIMITS)
        .map_err(invalid)?;
        let coordinate = AssetCoordinate {
            asset_key_id: asset_id.clone(),
            scope: DeploymentScope {
                name: vec!["local_preview".into()],
                account_scope: "local".into(),
                resource_scope: "preview".into(),
            },
            partition: Some(PartitionCoordinate {
                space_revision_id: space["record_id"]
                    .as_str()
                    .ok_or(CommandError::Format)?
                    .into(),
                values,
            }),
        };
        let declaration = json!(Retained {
            mapped_window_sink_v1: self
        });
        let revision = blob_digest(&canonical(&declaration, LIMITS).map_err(invalid)?);
        let coord_id = coordinate.id(LIMITS).map_err(invalid)?;
        let binding = content_id(
            "asset_binding",
            &json!({"mapped_window_sink": RUN, "coordinate": coord_id,
                    "revision": revision, "task": self.sink}),
            LIMITS,
        )
        .map_err(invalid)?;
        let slot = ScopedOutputSlot {
            coordinate: coord_id,
            binding,
            scope: AssetWriteScope {
                asset: StableKey::new(&asset_id).map_err(invalid)?,
                partition: Some(
                    StableKey::new(&format!("civil-day:{}", day.start())).map_err(invalid)?,
                ),
            },
        };
        let contract =
            MaterializedOutputContract::new_scoped(vec![slot.clone()]).map_err(invalid)?;
        let writes = contract.writes(NAMESPACE).map_err(invalid)?;
        let make = |task, inputs, output_contract| Invocation {
            id: InvocationId {
                run: RUN.into(),
                revision: revision.clone(),
                task,
            },
            definition: revision.clone(),
            inputs,
            output_contract,
            loss_policy: LossPolicy::Hold,
        };
        let empty_inputs = input_bindings_digest(&BTreeMap::new())?;
        let roots = producers
            .iter()
            .map(|task| {
                make(
                    task.clone(),
                    empty_inputs.clone(),
                    local_preview::output_contract(),
                )
            })
            .collect::<Vec<_>>();
        let sink = make(
            self.sink.clone(),
            input_bindings_digest(&self.inputs)?,
            contract.digest(),
        );
        let pin = MappedWindowSinkPin {
            invocation: sink.id.clone(),
            inputs: self.inputs.clone(),
            coordinate,
            slot,
            calendar_contract_id: calendar.contract_id().into(),
            utc_intervals,
            output_contract: sink.output_contract.clone(),
        };
        Ok(Prepared {
            pin,
            roots,
            sink,
            predecessors: producers.into_iter().collect(),
            contract,
            writes,
        })
    }
}

/// Check the reserved envelope, not the general scalar/named plan encodings.
pub(super) fn present(tx: &Connection) -> Result<bool> {
    if tx.pragma_query_value(None, "user_version", |row| row.get::<_, i32>(0))?
        != ORDINARY_FORMAT_VERSION
    {
        return Ok(false);
    }
    Ok(tx.query_row(
        "SELECT coalesce(substr(ordinary_input_bindings, 1, length(?1)) = ?1, 0)
         FROM deployment WHERE singleton = 1",
        [PREFIX],
        |row| row.get(0),
    )?)
}

impl Prepared {
    fn verify(&self, tx: &Connection) -> Result<()> {
        require(preview_retry::unconfigured_route(tx)?)?;
        require(tx.query_row(
            "SELECT count(*) = ?1 FROM (SELECT 1 FROM invocation LIMIT ?2)",
            params![self.roots.len() as i64 + 1, MAX_TASKS + 1],
            |row| row.get(0),
        )?)?;
        for root in &self.roots {
            preview_retry::verify_pins(tx, root, &[], None, None)?;
            require(write_scope::matches_declaration(tx, &root.id, None)?)?;
        }
        let id = &self.sink.id;
        let stored = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
        let expected =
            serde_json::to_string(&self.predecessors).map_err(|_| CommandError::Format)?;
        let scoped = tx.query_row(
            "SELECT scope_count = 1 AND capture_contract IS NULL AND consumption_contract IS NULL
                AND protected_binding IS NULL AND protected_consumption IS NULL
                AND once_only = 0 AND gated_dispatch = 0 AND gated_recipe IS NULL
                AND named_returns IS NULL AND named_only = 0 AND combined_plan IS NULL
             FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |row| row.get::<_, bool>(0),
        )?;
        require(
            scoped
                && stored.invocation == self.sink
                && stored.predecessors == expected
                && stored.retry.is_none()
                && stored.placement.is_none()
                && !stored.all_done
                && stored.deadline_at_ms.is_none()
                && !executable_origin::guarded(tx, id)?
                && coverage::read_contract(tx, id)?.as_deref()
                    == Some(&self.contract.canonical_json())
                && write_scope::matches_declaration(tx, id, Some(&self.writes))?,
        )
    }
}

impl SqliteTaskStore {
    /// Atomically stage one output authority and its exact same-run edges in a
    /// fresh ordinary SQLite deployment. Does not enable mapped sink claims.
    pub fn submit_mapped_window_sink(
        &mut self,
        request: &MappedWindowSink,
    ) -> Result<MappedWindowSinkPin> {
        require(
            self.deployment.namespace == NAMESPACE
                && matches!(self.schema, NativeSchema::Configured),
        )?;
        let plan = request.prepare()?;
        let contract = plan.contract.canonical_json();
        self.write(|tx, deployment| {
            require_fresh(tx)?;
            require(
                tx.query_row("SELECT highwater = 0 FROM write_generation", [], |r| {
                    r.get(0)
                })?,
            )?;
            for root in &plan.roots {
                Self::prepare_bound_submission(root, None, &[], None, None, None)?(tx, deployment)?;
            }
            Self::prepare_bound_submission(
                &plan.sink,
                None,
                &plan.predecessors,
                Some(&plan.writes),
                Some(&contract),
                None,
            )?(tx, deployment)?;
            ordinary_inputs::write(
                tx,
                &Retained {
                    mapped_window_sink_v1: request,
                },
            )?;
            plan.verify(tx)
        })?;
        Ok(plan.pin)
    }

    /// Passive read of only the requested native authority, with no worker or CAS.
    pub fn read_mapped_window_sink_pin(
        &self,
        incarnation: &str,
        revision: &str,
    ) -> Result<MappedWindowSinkPin> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && self.deployment.namespace == NAMESPACE
                && self.deployment.incarnation == incarnation
                && valid_digest(revision),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        require(present(&tx)?)?;
        let raw = ordinary_inputs::read_bytes(&tx)?.ok_or(CommandError::Format)?;
        let retained: Retained<MappedWindowSink> =
            serde_json::from_slice(&raw).map_err(|_| CommandError::Format)?;
        require(serde_json::to_vec(&retained).map_err(|_| CommandError::Format)? == raw)?;
        let plan = retained.mapped_window_sink_v1.prepare()?;
        require(plan.pin.invocation.revision == revision)?;
        plan.verify(&tx)?;
        tx.commit()?;
        Ok(plan.pin)
    }
}

#[cfg(test)]
mod tests;
