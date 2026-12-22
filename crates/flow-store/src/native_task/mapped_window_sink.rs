//! Exact SQLite civil and mixed sinks and their inline scalar DATA roots.
use super::*;
use flow_model::{
    Limits,
    asset::{AssetKey, AssetPayload, DeploymentScope, PartitionCoordinate, PartitionSpace},
    calendar::{OffsetInterval, PinnedCalendar},
    identity::{blob_digest, canonical, content_id},
    partition::window::{LocalGrain, LocalWindow},
    protected_admission::{StableKey, WriteSet},
    release::AssetCoordinate,
    result_bundle::{
        AssetWriteScope, Coverage, MaterializedOutputContract, NativeMaterialization, ResultBundle,
        ScopedOutputSlot,
    },
};
use local_preview::{
    NAMESPACE, READY_PAGE, ROUTE_TASKS, RUN, input_bindings_digest, require_fresh,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

const PREFIX: &[u8] = br#"{"mapped_window_sink_v1":"#;
const MIXED_PREFIX: &[u8] = br#"{"mapped_window_sink_v2":"#;
const TWO_DAY_PREFIX: &[u8] = br#"{"mapped_window_sink_v3":"#;
const LIMITS: Limits = Limits {
    bytes: 64 * 1024,
    depth: 16,
    nodes: 4096,
    integer_digits: 20,
};
const MAX_TZIF: usize = 16 * 1024;
pub const MAX_OUTPUT_BYTES: u64 = 64 * 1024;
// Only a newly submitted mapped graph installs this extension, in its pin
// transaction. Older pin-only graphs remain readable but cannot claim a sink.
pub(super) const CLAIM_SCHEMA: &str = "
CREATE TABLE mapped_window_sink_claim (
    attempt TEXT PRIMARY KEY NOT NULL REFERENCES attempt (id),
    generation INTEGER NOT NULL UNIQUE REFERENCES write_reservation (generation),
    commitment TEXT NOT NULL CHECK (length(commitment) = 71)
) STRICT, WITHOUT ROWID;
CREATE TRIGGER mapped_window_sink_claim_no_update BEFORE UPDATE ON mapped_window_sink_claim
BEGIN SELECT RAISE(ABORT, 'mapped sink claim is immutable'); END;
CREATE TRIGGER mapped_window_sink_claim_no_delete BEFORE DELETE ON mapped_window_sink_claim
BEGIN SELECT RAISE(ABORT, 'mapped sink claim is immutable'); END;
CREATE TRIGGER mapped_window_sink_claim_no_replace BEFORE INSERT ON mapped_window_sink_claim
WHEN EXISTS (SELECT 1 FROM mapped_window_sink_claim)
BEGIN SELECT RAISE(ABORT, 'mapped sink claim is immutable'); END;";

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

/// One indivisible civil + whole-asset result on the same mapped invocation.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MappedWindowMixedSink {
    pub civil: MappedWindowSink,
    pub unpartitioned_asset: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetainedMixed<T> {
    mapped_window_sink_v2: T,
}

/// Two or more days of the same civil asset, in strictly increasing local
/// date order within one month, plus a distinct whole asset. Every slot is
/// required. `further_day_start_local_seconds` selects days after the second
/// one; it is omitted from the retained envelope when empty, so a two-day
/// request keeps its original encoding and plan revision.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MappedWindowTwoDaySink {
    pub civil: MappedWindowSink,
    pub second_day_start_local_seconds: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub further_day_start_local_seconds: Vec<i64>,
    pub unpartitioned_asset: String,
}

/// Selected days per v3 request. A month bounds the strictly increasing
/// local days, so this is the calendar bound rather than a preview cap.
pub const MAX_MAPPED_DAYS: usize = 31;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetainedTwoDay<T> {
    mapped_window_sink_v3: T,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct MappedWindowTwoDayPin {
    pub invocation: InvocationId,
    pub inputs: BTreeMap<String, String>,
    pub calendar_contract_id: String,
    pub output_contract: String,
    pub civil_asset: String,
    /// At least two, in strictly increasing local date order.
    pub days: Vec<MappedWindowDaySlot>,
    pub unpartitioned_asset: String,
    pub unpartitioned_coordinate: AssetCoordinate,
    pub unpartitioned_slot: ScopedOutputSlot,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct MappedWindowDaySlot {
    pub day_start_local_seconds: i64,
    pub coordinate: AssetCoordinate,
    pub slot: ScopedOutputSlot,
    pub utc_intervals: Vec<OffsetInterval>,
}

#[derive(Debug, PartialEq)]
pub struct MappedWindowTwoDayEvidence {
    pub requested_coverage: MappedWindowTwoDayPin,
    pub accepted_coverage: Option<MappedWindowTwoDayAcceptance>,
    pub inputs: BTreeMap<String, Option<Completion>>,
}

#[derive(Debug, PartialEq)]
pub struct MappedWindowTwoDayAcceptance {
    pub receipt: Receipt,
    /// In the same date order as the request; matched by coordinate AND binding.
    pub days: Vec<NativeMaterialization>,
    pub unpartitioned: NativeMaterialization,
}

#[derive(Clone, Copy)]
pub(super) enum ExpectedPin<'a> {
    Legacy(&'a MappedWindowSinkPin),
    TwoDay(&'a MappedWindowTwoDayPin),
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mixed: Option<MappedWindowMixedSlots>,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct MappedWindowMixedSlots {
    pub civil_asset: String,
    pub unpartitioned_asset: String,
    pub coordinate: AssetCoordinate,
    pub slot: ScopedOutputSlot,
}

/// Passive native evidence; a request is never used as acceptance evidence.
#[derive(Debug, PartialEq)]
pub struct MappedWindowSinkEvidence {
    pub requested_coverage: MappedWindowSinkPin,
    pub accepted_coverage: Option<MappedWindowSinkAcceptance>,
    pub inputs: BTreeMap<String, Option<Completion>>,
}

#[derive(Debug, PartialEq)]
pub struct MappedWindowSinkAcceptance {
    pub receipt: Receipt,
    pub materialization: NativeMaterialization,
    pub unpartitioned: Option<NativeMaterialization>,
}

struct Prepared {
    pin: MappedWindowSinkPin,
    /// The first selected day's start and every later selected day.
    two_day: Option<(i64, Vec<MappedWindowDaySlot>)>,
    roots: Vec<Invocation>,
    sink: Invocation,
    predecessors: Vec<String>,
    contract: MaterializedOutputContract,
    writes: WriteSet,
}

enum Shape<'a> {
    Single,
    Mixed(&'a str),
    TwoDay {
        later_days: &'a [i64],
        sibling: &'a str,
    },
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
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| Ok(nibble(pair[0])? * 16 + nibble(pair[1])?))
        .collect()
}

impl MappedWindowSink {
    /// Resolve a declaration without creating a deployment or granting a fence.
    pub fn requested_pin(&self) -> Result<MappedWindowSinkPin> {
        Ok(self.prepare()?.pin)
    }

    fn prepare(&self) -> Result<Prepared> {
        self.prepare_outputs(
            Shape::Single,
            &json!(Retained {
                mapped_window_sink_v1: self
            }),
        )
    }

    fn prepare_outputs(
        &self,
        shape: Shape<'_>,
        declaration: &serde_json::Value,
    ) -> Result<Prepared> {
        require(
            valid_digest(&self.graph_revision)
                && valid_digest(&self.window_pin)
                && self.exact_input_pin.as_deref().is_none_or(valid_digest)
                && valid_key(&self.sink)
                && self.inputs.len() < ROUTE_TASKS as usize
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
        require(month.start() == self.anchor_local_seconds)?;
        let day = Self::selected_day(month, self.day_start_local_seconds)?;
        let later = match shape {
            Shape::TwoDay { later_days, .. } => {
                require(!later_days.is_empty() && later_days.len() < MAX_MAPPED_DAYS)?;
                let mut previous = day.start();
                let mut selected = Vec::with_capacity(later_days.len());
                for &start in later_days {
                    require(start > previous)?;
                    selected.push(Self::selected_day(month, start)?);
                    previous = start;
                }
                Some(selected)
            }
            _ => None,
        };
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
        let revision = blob_digest(&canonical(declaration, LIMITS).map_err(invalid)?);
        let MappedWindowDaySlot {
            day_start_local_seconds,
            coordinate,
            slot,
            utc_intervals,
        } = self.civil_output(day, &calendar, &revision, &mut charge)?;
        let mut slots = vec![slot.clone()];
        let two_day = later
            .map(|later| {
                let later = later
                    .into_iter()
                    .map(|day| {
                        let output = self.civil_output(day, &calendar, &revision, &mut charge)?;
                        slots.push(output.slot.clone());
                        Ok::<_, CommandError>(output)
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok::<_, CommandError>((day_start_local_seconds, later))
            })
            .transpose()?;
        let sibling = match shape {
            Shape::Single => None,
            Shape::Mixed(asset) | Shape::TwoDay { sibling: asset, .. } => Some(asset),
        };
        let mixed = if let Some(asset) = sibling {
            let (coordinate, sibling_slot) = self.output(asset, None, None, &revision)?;
            require(slot.scope.asset != sibling_slot.scope.asset)?;
            slots.push(sibling_slot.clone());
            Some(MappedWindowMixedSlots {
                civil_asset: self.asset.clone(),
                unpartitioned_asset: asset.into(),
                coordinate,
                slot: sibling_slot,
            })
        } else {
            None
        };
        let contract = MaterializedOutputContract::new_scoped(slots).map_err(invalid)?;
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
            mixed,
        };
        Ok(Prepared {
            pin,
            two_day,
            roots,
            sink,
            predecessors: producers.into_iter().collect(),
            contract,
            writes,
        })
    }

    fn selected_day(month: LocalWindow, start: i64) -> Result<LocalWindow> {
        let day = LocalWindow::containing(LocalGrain::Day, start, 0).map_err(invalid)?;
        require(day.start() == start && start >= month.start() && day.end() <= month.end())?;
        Ok(day)
    }

    fn civil_output(
        &self,
        day: LocalWindow,
        calendar: &PinnedCalendar,
        revision: &str,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<MappedWindowDaySlot> {
        let utc_intervals = calendar
            .resolve_local_window_unique_boundaries(day, LIMITS, charge)
            .map_err(invalid)?;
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
        let (coordinate, slot) = self.output(
            &self.asset,
            Some(PartitionCoordinate {
                space_revision_id: space["record_id"]
                    .as_str()
                    .ok_or(CommandError::Format)?
                    .into(),
                values,
            }),
            Some(StableKey::new(&format!("civil-day:{}", day.start())).map_err(invalid)?),
            revision,
        )?;
        Ok(MappedWindowDaySlot {
            day_start_local_seconds: day.start(),
            coordinate,
            slot,
            utc_intervals,
        })
    }

    fn output(
        &self,
        key: &str,
        partition: Option<PartitionCoordinate>,
        slice: Option<StableKey>,
        revision: &str,
    ) -> Result<(AssetCoordinate, ScopedOutputSlot)> {
        require(local_preview::valid_preview_asset_key(key))?;
        let (namespace, path) = key.split_once(':').ok_or(Rejection::Invalid)?;
        let asset = AssetKey::new(
            namespace,
            &path.split('/').map(str::to_owned).collect::<Vec<_>>(),
            LIMITS,
        )
        .map_err(invalid)?;
        let asset_id = content_id("asset_key", &json!(asset), LIMITS).map_err(invalid)?;
        let coordinate = AssetCoordinate {
            asset_key_id: asset_id.clone(),
            scope: DeploymentScope {
                name: vec!["local_preview".into()],
                account_scope: "local".into(),
                resource_scope: "preview".into(),
            },
            partition,
        };
        let coord_id = coordinate.id(LIMITS).map_err(invalid)?;
        let binding = content_id(
            "asset_binding",
            &json!({"mapped_window_sink": RUN, "coordinate": coord_id,
                    "revision": revision, "task": self.sink}),
            LIMITS,
        )
        .map_err(invalid)?;
        Ok((
            coordinate,
            ScopedOutputSlot {
                coordinate: coord_id,
                binding,
                scope: AssetWriteScope {
                    asset: StableKey::new(&asset_id).map_err(invalid)?,
                    partition: slice,
                },
            },
        ))
    }
}

impl MappedWindowMixedSink {
    pub fn requested_pin(&self) -> Result<MappedWindowSinkPin> {
        Ok(self.prepare()?.pin)
    }

    fn prepare(&self) -> Result<Prepared> {
        require(self.civil.inputs.len() >= 2 && self.civil.exact_input_pin.is_some())?;
        self.civil.prepare_outputs(
            Shape::Mixed(&self.unpartitioned_asset),
            &json!(RetainedMixed {
                mapped_window_sink_v2: self
            }),
        )
    }
}

impl MappedWindowTwoDaySink {
    pub fn requested_pin(&self) -> Result<MappedWindowTwoDayPin> {
        self.prepare()?.two_day_pin()
    }

    fn prepare(&self) -> Result<Prepared> {
        require(
            self.civil.inputs.len() >= 2
                && self.civil.exact_input_pin.is_some()
                && self.further_day_start_local_seconds.len() < MAX_MAPPED_DAYS - 1,
        )?;
        let later_days: Vec<i64> = std::iter::once(self.second_day_start_local_seconds)
            .chain(self.further_day_start_local_seconds.iter().copied())
            .collect();
        self.civil.prepare_outputs(
            Shape::TwoDay {
                later_days: &later_days,
                sibling: &self.unpartitioned_asset,
            },
            &json!(RetainedTwoDay {
                mapped_window_sink_v3: self
            }),
        )
    }
}

/// Check the reserved envelope, not the general scalar/named plan encodings.
/// Workspace catalog read of a retained v3 two-day sink in the caller's
/// snapshot: `None` for any other mapped sink version or no mapped sink.
/// Uses the same verified plan, claim and receipt checks as the stopped read.
pub(super) fn catalog_two_day(
    tx: &Connection,
    deployment: &Deployment,
) -> Result<Option<MappedWindowTwoDayEvidence>> {
    if !present(tx)? {
        return Ok(None);
    }
    let plan = retained(tx, deployment, None)?;
    if plan.two_day.is_none() {
        return Ok(None);
    }
    let pin = plan.two_day_pin()?;
    let accepted_coverage = plan
        .accepted(tx, deployment)?
        .map(|mut accepted| {
            let days = pin
                .days
                .iter()
                .map(|day| accepted.take(&day.slot))
                .collect::<Result<Vec<_>>>()?;
            let unpartitioned = accepted.take(&pin.unpartitioned_slot)?;
            Ok::<_, CommandError>(MappedWindowTwoDayAcceptance {
                receipt: accepted.finish()?,
                days,
                unpartitioned,
            })
        })
        .transpose()?;
    Ok(Some(MappedWindowTwoDayEvidence {
        requested_coverage: pin,
        accepted_coverage,
        inputs: plan.input_evidence(tx, deployment)?,
    }))
}

pub(super) fn present(tx: &Connection) -> Result<bool> {
    if tx.pragma_query_value(None, "user_version", |row| row.get::<_, i32>(0))?
        != ORDINARY_FORMAT_VERSION
    {
        return Ok(false);
    }
    Ok(tx.query_row(
        "SELECT coalesce(substr(ordinary_input_bindings, 1, length(?1)) = ?1
                 OR substr(ordinary_input_bindings, 1, length(?2)) = ?2
                 OR substr(ordinary_input_bindings, 1, length(?3)) = ?3, 0)
         FROM deployment WHERE singleton = 1",
        [PREFIX, MIXED_PREFIX, TWO_DAY_PREFIX],
        |row| row.get(0),
    )?)
}

impl Prepared {
    fn verify_expected(&self, expected: ExpectedPin<'_>) -> Result<()> {
        require(match expected {
            ExpectedPin::Legacy(pin) => self.legacy_pin()? == pin,
            ExpectedPin::TwoDay(pin) => &self.two_day_pin()? == pin,
        })
    }

    fn legacy_pin(&self) -> Result<&MappedWindowSinkPin> {
        require(self.two_day.is_none())?;
        Ok(&self.pin)
    }

    fn two_day_pin(&self) -> Result<MappedWindowTwoDayPin> {
        let (start, later) = self.two_day.as_ref().ok_or(Rejection::Invalid)?;
        let mixed = self.pin.mixed.as_ref().ok_or(CommandError::Format)?;
        let first = MappedWindowDaySlot {
            day_start_local_seconds: *start,
            coordinate: self.pin.coordinate.clone(),
            slot: self.pin.slot.clone(),
            utc_intervals: self.pin.utc_intervals.clone(),
        };
        Ok(MappedWindowTwoDayPin {
            invocation: self.pin.invocation.clone(),
            inputs: self.pin.inputs.clone(),
            calendar_contract_id: self.pin.calendar_contract_id.clone(),
            output_contract: self.pin.output_contract.clone(),
            civil_asset: mixed.civil_asset.clone(),
            days: std::iter::once(first)
                .chain(later.iter().cloned())
                .collect(),
            unpartitioned_asset: mixed.unpartitioned_asset.clone(),
            unpartitioned_coordinate: mixed.coordinate.clone(),
            unpartitioned_slot: mixed.slot.clone(),
        })
    }

    fn verify(&self, tx: &Connection) -> Result<()> {
        require(preview_retry::unconfigured_route(tx)?)?;
        require(tx.query_row(
            "SELECT count(*) = ?1 FROM (SELECT 1 FROM invocation LIMIT ?2)",
            params![self.roots.len() as i64 + 1, ROUTE_TASKS + 1],
            |row| row.get(0),
        )?)?;
        for root in &self.roots {
            preview_retry::verify_pins(tx, root, &[], None)?;
            require(write_scope::matches_declaration(tx, &root.id, None)?)?;
        }
        let id = &self.sink.id;
        let stored = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
        let expected =
            serde_json::to_string(&self.predecessors).map_err(|_| CommandError::Format)?;
        let scoped = tx.query_row(
            "SELECT scope_count = ?4 AND capture_contract IS NULL AND consumption_contract IS NULL
                AND protected_binding IS NULL AND protected_consumption IS NULL
                AND once_only = 0 AND gated_dispatch = 0 AND gated_recipe IS NULL
                AND named_returns IS NULL AND named_only = 0 AND combined_plan IS NULL
                AND preview_materialization_assets IS NULL
             FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task, self.slot_count() as i64],
            |row| row.get::<_, bool>(0),
        )?;
        require(
            scoped
                && stored.invocation == self.sink
                && stored.predecessors == expected
                && stored.retry.is_none()
                && !stored.all_done
                && stored.deadline_at_ms.is_none()
                && !executable_origin::guarded(tx, id)?
                && coverage::read_contract(tx, id)?.as_deref()
                    == Some(&self.contract.canonical_json())
                && write_scope::matches_declaration(tx, id, Some(&self.writes))?,
        )
    }

    fn data_receipts(
        &self,
        tx: &Connection,
        deployment: &Deployment,
    ) -> Result<Option<Vec<Receipt>>> {
        self.roots
            .iter()
            .map(|root| Self::data_receipt(tx, deployment, &root.id))
            .collect::<Result<Vec<_>>>()
            .map(|receipts| receipts.into_iter().collect())
    }

    fn data_receipt(
        tx: &Connection,
        deployment: &Deployment,
        id: &InvocationId,
    ) -> Result<Option<Receipt>> {
        let row = tx
            .query_row(
                "SELECT a.commit_id, a.digest, a.bundle, t.id, t.worker
                 FROM accepted a JOIN invocation i USING (run, revision, task, epoch)
                 JOIN attempt t USING (run, revision, task, epoch)
                 JOIN worker w ON w.incarnation = t.worker AND w.deployment = t.deployment
                 WHERE (a.run, a.revision, a.task) = (?1, ?2, ?3)
                   AND a.epoch = 1 AND i.state = 'accepted' AND t.state = 'accepted'
                   AND t.deployment = ?4 AND t.dispatch_gate IS NULL
                   AND t.named_input IS NULL AND a.succeeded = 1 AND length(a.bundle) <= 512
                   AND a.captured = 0 AND a.reconciled = 0 AND a.consumption IS NULL
                   AND a.named_bundle = 0 AND a.named_input IS NULL",
                params![id.run, id.revision, id.task, deployment.incarnation],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Vec<u8>>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                },
            )
            .optional()?;
        let Some((commit, outcome, bytes, attempt, worker_incarnation)) = row else {
            return Ok(None);
        };
        let fence = Fence {
            deployment: deployment.clone(),
            invocation: id.clone(),
            epoch: 1,
            attempt,
            worker_incarnation,
        };
        require(
            valid_fence(&fence)
                && valid_key(&commit)
                && bundle::decode_retained_bundle(&bytes, true, &outcome, NAMESPACE)?
                    .is_inline_ordinary(),
        )?;
        Ok(Some(Receipt {
            completion: Completion {
                fence,
                commit,
                outcome,
                status: OutcomeStatus::Succeeded,
            },
        }))
    }

    fn check_output(&self, bundle: &ResultBundle) -> Result<()> {
        require(
            bundle.workspace() == NAMESPACE
                && self.contract.matches(bundle)
                && materialization::local_outputs(bundle).is_some_and(|outputs| {
                    outputs.len() == self.slot_count()
                        && outputs
                            .iter()
                            .try_fold(MAX_OUTPUT_BYTES, |remaining, output| {
                                match &output.coverage {
                                    Coverage::Materialized(reference) => {
                                        remaining.checked_sub(reference.byte_count())
                                    }
                                    _ => None,
                                }
                            })
                            .is_some()
                }),
        )
    }

    fn slot_count(&self) -> usize {
        1 + usize::from(self.pin.mixed.is_some())
            + self.two_day.as_ref().map_or(0, |(_, later)| later.len())
    }

    fn accepted(&self, tx: &Connection, deployment: &Deployment) -> Result<Option<Accepted>> {
        let id = &self.sink.id;
        let commit: Option<String> = tx.query_row(
            "SELECT commit_id FROM accepted WHERE (run,revision,task) = (?1,?2,?3) AND succeeded = 1",
            params![id.run, id.revision, id.task],
            |r| r.get(0),
        ).optional()?;
        let Some(commit) = commit else {
            return Ok(None);
        };
        let lookup = lookup(tx, NAMESPACE, &commit)?.ok_or(CommandError::Format)?;
        let bundle =
            SqliteTaskStore::read_bundle_at(tx, NAMESPACE, &commit)?.ok_or(CommandError::Format)?;
        require(
            valid_key(&commit)
                && lookup.completion.fence.deployment == *deployment
                && lookup.completion.outcome == bundle.outcome_digest(),
        )?;
        self.check_output(&bundle)?;
        verify_claim(tx, self, &lookup.completion.fence, true)?;
        Ok(Some(Accepted {
            receipt: lookup,
            outputs: NativeMaterialization::from_accepted_bundle(&commit, &bundle),
        }))
    }

    fn input_evidence(
        &self,
        tx: &Connection,
        deployment: &Deployment,
    ) -> Result<BTreeMap<String, Option<Completion>>> {
        self.pin
            .inputs
            .iter()
            .map(|(input, producer)| {
                let id = InvocationId {
                    task: producer.clone(),
                    ..self.sink.id.clone()
                };
                Ok((
                    input.clone(),
                    Self::data_receipt(tx, deployment, &id)?.map(|receipt| receipt.completion),
                ))
            })
            .collect()
    }
}

struct Accepted {
    receipt: Receipt,
    outputs: Vec<NativeMaterialization>,
}

impl Accepted {
    fn take(&mut self, slot: &ScopedOutputSlot) -> Result<NativeMaterialization> {
        let index = self
            .outputs
            .iter()
            .position(|row| row.coordinate == slot.coordinate && row.binding == slot.binding)
            .ok_or(CommandError::Format)?;
        Ok(self.outputs.remove(index))
    }

    fn finish(self) -> Result<Receipt> {
        require(self.outputs.is_empty())?;
        Ok(self.receipt)
    }
}

fn retained(tx: &Connection, deployment: &Deployment, revision: Option<&str>) -> Result<Prepared> {
    require(deployment.namespace == NAMESPACE && present(tx)?)?;
    require_active(tx, deployment)?;
    let raw = ordinary_inputs::read_bytes(tx)?.ok_or(CommandError::Format)?;
    require(raw.len() <= LIMITS.bytes)?;
    fn decode<T: serde::de::DeserializeOwned + Serialize>(raw: &[u8]) -> Result<T> {
        let retained = serde_json::from_slice(raw).map_err(|_| CommandError::Format)?;
        require(serde_json::to_vec(&retained).map_err(|_| CommandError::Format)? == raw)?;
        Ok(retained)
    }
    let plan = if raw.starts_with(TWO_DAY_PREFIX) {
        decode::<RetainedTwoDay<MappedWindowTwoDaySink>>(&raw)?
            .mapped_window_sink_v3
            .prepare()?
    } else if raw.starts_with(MIXED_PREFIX) {
        decode::<RetainedMixed<MappedWindowMixedSink>>(&raw)?
            .mapped_window_sink_v2
            .prepare()?
    } else {
        decode::<Retained<MappedWindowSink>>(&raw)?
            .mapped_window_sink_v1
            .prepare()?
    };
    require(revision.is_none_or(|rev| plan.sink.id.revision == rev))?;
    plan.verify(tx)?;
    Ok(plan)
}

pub(super) fn check_claim(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    expected: Option<ExpectedPin<'_>>,
) -> Result<bool> {
    if expected.is_none() && (id.run != RUN || !present(tx)?) {
        return Ok(true);
    }
    let plan = retained(tx, deployment, Some(&id.revision))?;
    if let Some(expected) = expected {
        require(&plan.sink.id == id)?;
        plan.verify_expected(expected)?;
        return Ok(plan.data_receipts(tx, deployment)?.is_some());
    }
    // The scalar roots remain ordinary; the sink requires the explicit route.
    Ok(plan.roots.iter().any(|root| &root.id == id))
}

fn commitment(fence: &Fence, generation: i64, receipts: &[Receipt]) -> Result<String> {
    let bytes = serde_json::to_vec(&("mapped_window_sink_claim_v1", fence, generation, receipts))
        .map_err(|_| CommandError::Format)?;
    Ok(blob_digest(&bytes))
}

pub(super) fn retain_claim(
    tx: &Connection,
    fence: &Fence,
    generation: i64,
    evidence: &[PredecessorEvidence],
) -> Result<()> {
    require(fence.epoch == 1)?;
    let plan = retained(tx, &fence.deployment, Some(&fence.invocation.revision))?;
    let receipts = plan
        .data_receipts(tx, &fence.deployment)?
        .ok_or(CommandError::Format)?;
    require(
        fence.invocation == plan.sink.id
            && receipts.len() == evidence.len()
            && receipts.iter().zip(evidence).all(|(r, e)| {
                let c = &r.completion;
                c.fence.invocation.task == e.task && c.commit == e.commit && c.outcome == e.outcome
            }),
    )?;
    tx.execute(
        "INSERT INTO mapped_window_sink_claim VALUES (?1, ?2, ?3)",
        params![
            fence.attempt,
            generation,
            commitment(fence, generation, &receipts)?
        ],
    )?;
    Ok(())
}

fn verify_claim(tx: &Connection, plan: &Prepared, fence: &Fence, released: bool) -> Result<()> {
    require(fence.epoch == 1 && fence.invocation == plan.sink.id)?;
    let receipts = plan
        .data_receipts(tx, &fence.deployment)?
        .ok_or(CommandError::Format)?;
    let (generation, retained): (i64, String) = tx
        .query_row(
            "SELECT r.generation, c.commitment
             FROM mapped_window_sink_claim c JOIN write_reservation r USING (generation)
             JOIN attempt t USING (run,revision,task,epoch)
             JOIN invocation i USING (run,revision,task,epoch)
             JOIN worker w ON w.incarnation = t.worker AND w.deployment = t.deployment
             WHERE c.attempt = ?1 AND t.id = c.attempt AND t.worker = ?2 AND t.deployment = ?3
                AND (r.run,r.revision,r.task,r.epoch) = (?4,?5,?6,1) AND r.released = ?7
                AND t.state = ?8 AND i.state = ?9
                AND t.dispatch_gate IS NULL AND t.named_input IS NULL",
            params![
                fence.attempt,
                fence.worker_incarnation,
                fence.deployment.incarnation,
                fence.invocation.run,
                fence.invocation.revision,
                fence.invocation.task,
                released,
                if released { "accepted" } else { "dispatch" },
                if released { "accepted" } else { "claimed" },
            ],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or(Rejection::Stale)?;
    require(retained == commitment(fence, generation, &receipts)?)
}

/// Called within common fenced completion, including exact replay. No new
/// output route is admitted by the generic sliced-contract validator.
pub(super) fn validate_completion(
    tx: &Connection,
    deployment: &Deployment,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    replay: bool,
) -> Result<bool> {
    let fence = &completion.fence;
    if fence.invocation.run != RUN || !present(tx)? {
        return Ok(false);
    }
    let plan = retained(tx, deployment, Some(&fence.invocation.revision))?;
    if fence.invocation != plan.sink.id {
        return Ok(false);
    }
    if &fence.deployment != deployment {
        return Err(Rejection::Stale.into());
    }
    if !replay {
        active_deadline(tx, deployment, fence, now(tx)?)?;
    }
    match completion.status {
        OutcomeStatus::Succeeded => plan.check_output(bundle.ok_or(Rejection::Conflict)?)?,
        OutcomeStatus::Failed => require(bundle.is_none() && plan.pin.mixed.is_none())?,
    }
    // A v1 failed completion leaves the exclusion held. Its exact replay
    // publishes nothing and is checked by the ordinary full command comparison.
    if !replay || completion.status == OutcomeStatus::Succeeded {
        verify_claim(tx, &plan, fence, replay)?;
    }
    Ok(true)
}

impl SqliteTaskStore {
    /// Atomically stage one output authority and its exact same-run edges in a
    /// fresh ordinary SQLite deployment. Does not grant a live sink fence.
    pub fn submit_mapped_window_sink(
        &mut self,
        request: &MappedWindowSink,
    ) -> Result<MappedWindowSinkPin> {
        self.submit_mapped_window_plan(
            request.prepare()?,
            &Retained {
                mapped_window_sink_v1: request,
            },
        )
    }

    pub fn submit_mapped_window_mixed_sink(
        &mut self,
        request: &MappedWindowMixedSink,
    ) -> Result<MappedWindowSinkPin> {
        self.submit_mapped_window_plan(
            request.prepare()?,
            &RetainedMixed {
                mapped_window_sink_v2: request,
            },
        )
    }

    /// Seal the v3 cohort in a fresh SQLite deployment without reserving it.
    pub fn submit_mapped_window_two_day_sink(
        &mut self,
        request: &MappedWindowTwoDaySink,
    ) -> Result<MappedWindowTwoDayPin> {
        let plan = request.prepare()?;
        let pin = plan.two_day_pin()?;
        self.write_mapped_window_plan(
            &plan,
            &RetainedTwoDay {
                mapped_window_sink_v3: request,
            },
        )?;
        Ok(pin)
    }

    fn submit_mapped_window_plan(
        &mut self,
        plan: Prepared,
        request: &impl Serialize,
    ) -> Result<MappedWindowSinkPin> {
        plan.legacy_pin()?;
        self.write_mapped_window_plan(&plan, request)?;
        Ok(plan.pin)
    }

    fn write_mapped_window_plan(
        &mut self,
        plan: &Prepared,
        request: &impl Serialize,
    ) -> Result<()> {
        require(
            self.deployment.namespace == NAMESPACE
                && matches!(self.schema, NativeSchema::Configured),
        )?;
        let contract = plan.contract.canonical_json();
        self.write(|tx, deployment| {
            require_fresh(tx)?;
            require(
                tx.query_row("SELECT highwater = 0 FROM write_generation", [], |r| {
                    r.get(0)
                })?,
            )?;
            for root in &plan.roots {
                Self::prepare_bound_submission(root, &[], None, None, None)?(tx, deployment)?;
            }
            Self::prepare_bound_submission(
                &plan.sink,
                &plan.predecessors,
                Some(&plan.writes),
                Some(&contract),
                None,
            )?(tx, deployment)?;
            ordinary_inputs::write(tx, request)?;
            tx.execute_batch(CLAIM_SCHEMA)?;
            plan.verify(tx)
        })
    }

    /// Passive read of only the requested native authority, with no worker or CAS.
    pub fn read_mapped_window_sink_pin(
        &self,
        incarnation: &str,
        revision: &str,
    ) -> Result<MappedWindowSinkPin> {
        self.read_mapped_window_plan(incarnation, revision, |_, plan| {
            plan.legacy_pin()?;
            Ok(plan.pin)
        })
    }

    /// Read the complete exact v3 pin, not a v1/v2 projection of it.
    pub fn read_mapped_window_two_day_sink_pin(
        &self,
        incarnation: &str,
        revision: &str,
    ) -> Result<MappedWindowTwoDayPin> {
        self.read_mapped_window_plan(incarnation, revision, |_, plan| plan.two_day_pin())
    }

    /// Claim only a previously read exact pin, in the caller's exact
    /// incarnation. Scalar readiness cannot be used as sink authority.
    pub fn claim_mapped_window_sink(
        &mut self,
        incarnation: &str,
        expected: &MappedWindowSinkPin,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Admission>> {
        require(self.deployment.incarnation == incarnation)?;
        self.claim_inner(
            &expected.invocation,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::MappedWindowSink(ExpectedPin::Legacy(expected)),
        )
    }

    pub fn claim_mapped_window_two_day_sink(
        &mut self,
        incarnation: &str,
        expected: &MappedWindowTwoDayPin,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Admission>> {
        require(self.deployment.incarnation == incarnation)?;
        self.claim_inner(
            &expected.invocation,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::MappedWindowSink(ExpectedPin::TwoDay(expected)),
        )
    }

    /// For the exact mapped cohort only: wait for original dispatches to
    /// settle or recover, or for claimable work. Generic preview stays closed.
    pub fn mapped_window_sink_has_work(&self, expected: &MappedWindowSinkPin) -> Result<bool> {
        self.mapped_window_plan_has_work(&expected.invocation, ExpectedPin::Legacy(expected))
    }

    pub fn mapped_window_two_day_sink_has_work(
        &self,
        expected: &MappedWindowTwoDayPin,
    ) -> Result<bool> {
        self.mapped_window_plan_has_work(&expected.invocation, ExpectedPin::TwoDay(expected))
    }

    fn mapped_window_plan_has_work(
        &self,
        id: &InvocationId,
        expected: ExpectedPin<'_>,
    ) -> Result<bool> {
        let tx = self.conn.unchecked_transaction()?;
        let plan = retained(&tx, &self.deployment, Some(&id.revision))?;
        plan.verify_expected(expected)?;
        let active: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM attempt WHERE state = 'dispatch')",
            [],
            |row| row.get(0),
        )?;
        let page = ready_page(&tx, ORDINARY_READY_SQL, None, READY_PAGE)?;
        let ready = if !active && page.ready == std::slice::from_ref(&plan.sink.id) {
            plan.data_receipts(&tx, &self.deployment)?.is_some()
        } else {
            !page.ready.is_empty()
        };
        tx.commit()?;
        Ok(active || ready)
    }

    /// Resolve request and actual accepted output in the same snapshot. No CAS
    /// access, task code, or latest-materialization lookup is performed.
    pub fn read_mapped_window_sink_evidence(
        &self,
        incarnation: &str,
        revision: &str,
    ) -> Result<MappedWindowSinkEvidence> {
        self.read_mapped_window_plan(incarnation, revision, |tx, plan| {
            let pin = plan.legacy_pin()?;
            let accepted_coverage = plan
                .accepted(tx, &self.deployment)?
                .map(|mut accepted| {
                    let materialization = accepted.take(&pin.slot)?;
                    let unpartitioned = pin
                        .mixed
                        .as_ref()
                        .map(|mixed| accepted.take(&mixed.slot))
                        .transpose()?;
                    Ok::<_, CommandError>(MappedWindowSinkAcceptance {
                        receipt: accepted.finish()?,
                        materialization,
                        unpartitioned,
                    })
                })
                .transpose()?;
            let inputs = plan.input_evidence(tx, &self.deployment)?;
            Ok(MappedWindowSinkEvidence {
                requested_coverage: plan.pin,
                accepted_coverage,
                inputs,
            })
        })
    }

    /// Read the exact two days and whole asset with their one actual receipt.
    /// No CAS, worker, or latest-materialization lookup is used.
    pub fn read_mapped_window_two_day_sink_evidence(
        &self,
        incarnation: &str,
        revision: &str,
    ) -> Result<MappedWindowTwoDayEvidence> {
        self.read_mapped_window_plan(incarnation, revision, |tx, plan| {
            let pin = plan.two_day_pin()?;
            let accepted_coverage = plan
                .accepted(tx, &self.deployment)?
                .map(|mut accepted| {
                    let days = pin
                        .days
                        .iter()
                        .map(|day| accepted.take(&day.slot))
                        .collect::<Result<Vec<_>>>()?;
                    let unpartitioned = accepted.take(&pin.unpartitioned_slot)?;
                    Ok::<_, CommandError>(MappedWindowTwoDayAcceptance {
                        receipt: accepted.finish()?,
                        days,
                        unpartitioned,
                    })
                })
                .transpose()?;
            Ok(MappedWindowTwoDayEvidence {
                requested_coverage: pin,
                accepted_coverage,
                inputs: plan.input_evidence(tx, &self.deployment)?,
            })
        })
    }

    fn read_mapped_window_plan<T>(
        &self,
        incarnation: &str,
        revision: &str,
        project: impl FnOnce(&Connection, Prepared) -> Result<T>,
    ) -> Result<T> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && self.deployment.incarnation == incarnation
                && valid_digest(revision),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        let plan = retained(&tx, &self.deployment, Some(revision))?;
        let result = project(&tx, plan)?;
        tx.commit()?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests;
