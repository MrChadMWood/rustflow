//! Owner-pinned civil input selection over the stock ordinary SQLite DAG.
use super::Plan;
use crate::{
    partition_registry,
    private_operator_config::{read_private_config, validate_private_database},
    runner::wire::{
        BoundWindow, MappedWindowProfile as Profile, MonthlyExactInput, MonthlyWindowMember,
        identifier,
    },
};
use flow_core::partition::{inverse_with_meter, window};
use flow_model::{
    Error, Limits,
    asset::{AssetPayload, PartitionSpace},
    identity::{blob_digest, content_id},
    native_task::valid_digest,
    partition::{
        MappingRelation, PartitionSubset, PinnedSpace,
        membership::AxisDefinition,
        time::TimeAxisFields,
        window::{LocalGrain, LocalWindow},
    },
};
use flow_store::native_task::{
    CommandError, SqliteTaskStore,
    local_preview::ROUTE_TASKS,
    mapped_window_sink::{
        MappedWindowMixedSink, MappedWindowSink, MappedWindowSinkEvidence, MappedWindowSinkPin,
        MappedWindowTwoDayEvidence, MappedWindowTwoDayPin, MappedWindowTwoDaySink,
    },
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    path::Path,
};

const INVALID: Error = Error("INVALID_ORDINARY_MONTHLY_WINDOW");
const BINDING: Error = Error("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH");
const NATIVE: Error = Error("ORDINARY_MONTHLY_WINDOW_READ_UNCONFIRMED");
const LIMITS: Limits = Limits {
    bytes: 16 * 1024,
    depth: 16,
    nodes: 4096,
    integer_digits: 20,
};
const MAX_MEMBERS: usize = ROUTE_TASKS as usize - 1;

#[path = "ordinary_window/sparse.rs"]
mod sparse;

struct Prepared {
    window_pin: String,
    exact_input_pin: Option<String>,
    inputs: BTreeMap<String, String>,
    report: Value,
}

type ScalarSource<'a> = (PinnedSpace, Vec<&'a MonthlyWindowMember>, Option<String>);

pub(in crate::runner) enum Publication {
    Single(MappedWindowSink),
    Mixed(MappedWindowMixedSink),
    TwoDay(MappedWindowTwoDaySink),
}

#[derive(PartialEq)]
pub(in crate::runner) enum PublicationPin {
    Legacy(Box<MappedWindowSinkPin>),
    TwoDay(Box<MappedWindowTwoDayPin>),
}

type BoundPublication = (Publication, PublicationPin);

fn check_pins(
    exact: Option<&str>,
    publication: Option<&str>,
    args: &[OsString],
) -> Result<(), Error> {
    let args = match (publication, args) {
        (None, _) => args,
        (Some(pin), [exact_args @ .., flag, arg])
            if flag == "--publication-pin" && arg.to_str() == Some(pin) =>
        {
            exact_args
        }
        _ => return Err(BINDING),
    };
    match (exact, args) {
        (None, []) => Ok(()),
        (Some(pin), [arg]) if arg.to_str() == Some(pin) => Ok(()),
        _ => Err(BINDING),
    }
}

impl BoundWindow {
    pub(in crate::runner) fn validate(
        &self,
        plan: &Plan,
    ) -> Result<Option<BoundPublication>, Error> {
        let prepared = self.profile.prepare()?;
        self.profile.verify_inputs(plan, &prepared.inputs)?;
        let graph_revision = plan.graph_revision().map_err(|_| INVALID)?;
        let publication = prepared.publication(&self.profile, &graph_revision)?;
        match (&publication, &self.publication_profile) {
            (None, None) => {}
            (Some(_), Some(path)) => {
                let uid = rustix::process::getuid();
                if uid != rustix::process::geteuid() {
                    return Err(BINDING);
                }
                let owner: Profile = read_private_config(path, uid.as_raw(), 64 * 1024)?;
                if serde_json::to_vec(&owner).map_err(|_| INVALID)?
                    != serde_json::to_vec(&self.profile).map_err(|_| INVALID)?
                {
                    return Err(BINDING);
                }
            }
            _ => return Err(BINDING),
        }
        if prepared.window_pin != self.window_pin
            || prepared.exact_input_pin != self.exact_input_pin
            || self.profile.publication_pin(publication.as_ref())? != self.publication_pin
            || prepared.revision(&self.profile, &graph_revision, publication.as_ref())
                != self.plan_revision
        {
            return Err(BINDING);
        }
        Ok(publication)
    }
}

impl Prepared {
    fn publication(
        &self,
        profile: &Profile,
        graph_revision: &str,
    ) -> Result<Option<BoundPublication>, Error> {
        let mixed = profile.selected_mixed_publication.as_ref();
        let two_day = profile.selected_two_day_publication.as_ref();
        let Some(selection) = profile
            .selected_publication
            .as_ref()
            .or(mixed.map(|s| &s.civil))
            .or(two_day.map(|s| &s.civil))
        else {
            return Ok(None);
        };
        // `prepare` verifies the exact registered space before incorporating
        // its workspace, space and membership evidence in `window_pin`.
        // Reuse that pin on v3; keep legacy publication routes inline-only.
        if (profile.registered_source.is_some() && two_day.is_none())
            || !matches!(
                &profile.exact_input,
                Some(MonthlyExactInput::Unpartitioned { .. })
            )
            || self.inputs.len() < 2
        {
            return Err(BINDING);
        }
        let request = MappedWindowSink {
            graph_revision: graph_revision.into(),
            window_pin: self.window_pin.clone(),
            exact_input_pin: self.exact_input_pin.clone(),
            sink: profile.consumer.clone(),
            inputs: self.inputs.clone(),
            asset: selection.asset.clone(),
            anchor_local_seconds: profile
                .publication_month_start_local_seconds
                .unwrap_or(profile.anchor_local_seconds),
            day_start_local_seconds: selection.day_start_local_seconds,
            tzif_hex: profile.tzif_hex.clone(),
            horizon_start_utc: profile.horizon_start_utc,
            horizon_end_utc: profile.horizon_end_utc,
        };
        Ok(Some(if let Some(two_day) = two_day {
            let request = MappedWindowTwoDaySink {
                civil: request,
                second_day_start_local_seconds: two_day.second_day_start_local_seconds,
                further_day_start_local_seconds: two_day.further_day_start_local_seconds.clone(),
                unpartitioned_asset: two_day.unpartitioned_asset.clone(),
            };
            let pin = request.requested_pin().map_err(command_error)?;
            (
                Publication::TwoDay(request),
                PublicationPin::TwoDay(Box::new(pin)),
            )
        } else if let Some(mixed) = mixed {
            let request = MappedWindowMixedSink {
                civil: request,
                unpartitioned_asset: mixed.unpartitioned_asset.clone(),
            };
            let pin = request.requested_pin().map_err(command_error)?;
            (
                Publication::Mixed(request),
                PublicationPin::Legacy(Box::new(pin)),
            )
        } else {
            let pin = request.requested_pin().map_err(command_error)?;
            (
                Publication::Single(request),
                PublicationPin::Legacy(Box::new(pin)),
            )
        }))
    }

    fn revision(
        &self,
        profile: &Profile,
        graph_revision: &str,
        publication: Option<&BoundPublication>,
    ) -> String {
        publication.map_or_else(
            || {
                profile.scalar_revision(
                    graph_revision,
                    &self.window_pin,
                    self.exact_input_pin.as_deref(),
                )
            },
            |(_, pin)| pin.invocation().revision.clone(),
        )
    }
}

fn command_error(error: CommandError) -> Error {
    match error {
        CommandError::Rejected(_) => BINDING,
        _ => NATIVE,
    }
}

fn add_publication_evidence(report: &mut Value, evidence: &MappedWindowSinkEvidence) {
    let pin = &evidence.requested_coverage;
    report["requested_coverage"] = requested_coverage(pin);
    let mut rows = Vec::new();
    if let Some(accepted) = &evidence.accepted_coverage {
        let row = |materialization: &flow_model::result_bundle::NativeMaterialization| {
            json!({
                "receipt": accepted.receipt,
                "materialization_id": materialization.id,
                "coordinate": materialization.coordinate,
                "binding": materialization.binding,
                "artifact": materialization.artifact.to_value(),
            })
        };
        let mut civil = row(&accepted.materialization);
        if let (Some(mixed), Some(sibling)) = (&pin.mixed, &accepted.unpartitioned) {
            civil["asset"] = json!(mixed.civil_asset);
            let mut sibling = row(sibling);
            sibling["asset"] = json!(mixed.unpartitioned_asset);
            rows.extend([civil, sibling]);
        } else {
            rows.push(civil);
        }
    }
    report["accepted_coverage"] = json!(rows);
    report["output_evidence"] = json!(evidence.inputs);
}

pub(in crate::runner) fn day_key(day: i64) -> String {
    format!("civil-day:{day}")
}

pub(in crate::runner) const WHOLE_KEY: &str = "whole-asset";

impl PublicationPin {
    pub(in crate::runner) fn invocation(&self) -> &flow_model::native_task::InvocationId {
        match self {
            Self::Legacy(pin) => &pin.invocation,
            Self::TwoDay(pin) => &pin.invocation,
        }
    }

    pub(in crate::runner) fn output_contract(&self) -> &str {
        match self {
            Self::Legacy(pin) => &pin.output_contract,
            Self::TwoDay(pin) => &pin.output_contract,
        }
    }

    pub(in crate::runner) fn version(&self) -> u8 {
        match self {
            Self::Legacy(pin) => {
                if pin.mixed.is_some() {
                    2
                } else {
                    1
                }
            }
            Self::TwoDay(_) => 3,
        }
    }

    fn requested(&self) -> Value {
        let pin = match self {
            Self::Legacy(pin) => return requested_coverage(pin),
            Self::TwoDay(pin) => pin,
        };
        let mut rows = Vec::new();
        for day in &pin.days {
            let mut row = json!(day);
            row["slot_key"] = json!(day_key(day.day_start_local_seconds));
            row["asset"] = json!(pin.civil_asset);
            row["calendar_contract_id"] = json!(pin.calendar_contract_id);
            row["invocation"] = json!(pin.invocation);
            row["output_contract"] = json!(pin.output_contract);
            rows.push(row);
        }
        rows.push(json!({
            "slot_key": WHOLE_KEY,
            "asset": pin.unpartitioned_asset,
            "invocation": pin.invocation,
            "coordinate": pin.unpartitioned_coordinate,
            "slot": pin.unpartitioned_slot,
            "output_contract": pin.output_contract,
        }));
        json!(rows)
    }

    pub(in crate::runner) fn read_evidence(
        &self,
        store: &SqliteTaskStore,
        incarnation: &str,
        report: &mut Value,
    ) -> Result<bool, Error> {
        let revision = &self.invocation().revision;
        let accepted = match self {
            Self::Legacy(pin) => {
                let evidence = store
                    .read_mapped_window_sink_evidence(incarnation, revision)
                    .map_err(command_error)?;
                if evidence.requested_coverage != **pin {
                    return Err(BINDING);
                }
                add_publication_evidence(report, &evidence);
                evidence.accepted_coverage.is_some()
            }
            Self::TwoDay(pin) => {
                let evidence = store
                    .read_mapped_window_two_day_sink_evidence(incarnation, revision)
                    .map_err(command_error)?;
                if evidence.requested_coverage != **pin {
                    return Err(BINDING);
                }
                report["requested_coverage"] = self.requested();
                add_two_day_acceptance(report, &evidence);
                evidence.accepted_coverage.is_some()
            }
        };
        report["version"] = json!(self.version());
        Ok(accepted)
    }
}

fn add_two_day_acceptance(report: &mut Value, evidence: &MappedWindowTwoDayEvidence) {
    let mut rows = Vec::new();
    if let Some(accepted) = &evidence.accepted_coverage {
        let pin = &evidence.requested_coverage;
        let row =
            |key: &str,
             asset: &str,
             materialization: &flow_model::result_bundle::NativeMaterialization| {
                json!({
                    "slot_key": key,
                    "asset": asset,
                    "receipt": accepted.receipt,
                    "materialization_id": materialization.id,
                    "coordinate": materialization.coordinate,
                    "binding": materialization.binding,
                    "artifact": materialization.artifact.to_value(),
                })
            };
        for (day, materialization) in pin.days.iter().zip(&accepted.days) {
            rows.push(row(
                &day_key(day.day_start_local_seconds),
                &pin.civil_asset,
                materialization,
            ));
        }
        rows.push(row(
            WHOLE_KEY,
            &pin.unpartitioned_asset,
            &accepted.unpartitioned,
        ));
    }
    report["accepted_coverage"] = json!(rows);
    report["output_evidence"] = json!(evidence.inputs);
}

fn requested_coverage(pin: &MappedWindowSinkPin) -> Value {
    let Some(mixed) = &pin.mixed else {
        return json!([pin]);
    };
    let mut civil = json!(pin);
    civil
        .as_object_mut()
        .expect("pin serializes as an object")
        .remove("mixed");
    civil["asset"] = json!(mixed.civil_asset);
    json!([civil, {
        "asset": mixed.unpartitioned_asset,
        "invocation": pin.invocation,
        "coordinate": mixed.coordinate,
        "slot": mixed.slot,
        "output_contract": pin.output_contract,
    }])
}

pub(super) fn execute(verb: &str, args: &[OsString], uid: u32) -> Result<Value, Error> {
    if matches!(verb, "init-partitions" | "register-partition") {
        return partition_registry::execute(verb, args, uid);
    }
    let [path, operands @ ..] = args else {
        return Err(INVALID);
    };
    let profile: Profile = read_private_config(Path::new(path), uid, 64 * 1024)?;
    let prepared = profile.prepare()?;
    let mut report = prepared.report.clone();
    let window_pin = &prepared.window_pin;
    let exact_input_pin = &prepared.exact_input_pin;
    match (verb, operands) {
        ("bind-window" | "run-window", _) => {
            let plan = Plan::read(std::io::stdin().lock()).map_err(|_| INVALID)?;
            profile.verify_inputs(&plan, &prepared.inputs)?;
            let graph_revision = plan.graph_revision().map_err(|_| INVALID)?;
            let publication = prepared.publication(&profile, &graph_revision)?;
            let publication_pin = profile.publication_pin(publication.as_ref())?;
            let plan_revision = prepared.revision(&profile, &graph_revision, publication.as_ref());
            match (verb, operands) {
                ("bind-window", []) => {}
                ("run-window", [expected_pin, expected_revision, pins @ ..])
                    if expected_pin.to_str() == Some(window_pin)
                        && expected_revision.to_str() == Some(&plan_revision) =>
                {
                    check_pins(exact_input_pin.as_deref(), publication_pin.as_deref(), pins)?;
                    return Ok(json!(BoundWindow {
                        profile,
                        window_pin: window_pin.clone(),
                        exact_input_pin: exact_input_pin.clone(),
                        publication_pin,
                        plan_revision,
                        publication_profile: publication
                            .is_some()
                            .then(|| Path::new(path).to_owned()),
                    }));
                }
                _ => return Err(BINDING),
            }
            report["graph_revision"] = json!(graph_revision);
            report["plan_revision"] = json!(plan_revision);
            profile.report_publication_month(&mut report, publication_pin);
            if let Some((_, pin)) = publication {
                report["requested_coverage"] = pin.requested();
                report["version"] = json!(pin.version());
            }
        }
        ("inspect-window", [db, expected_pin, graph_revision, incarnation, pins @ ..]) => {
            if expected_pin.to_str() != Some(window_pin) {
                return Err(BINDING);
            }
            let graph_revision = graph_revision
                .to_str()
                .filter(|v| valid_digest(v))
                .ok_or(INVALID)?;
            let publication = prepared.publication(&profile, graph_revision)?;
            let publication_pin = profile.publication_pin(publication.as_ref())?;
            check_pins(exact_input_pin.as_deref(), publication_pin.as_deref(), pins)?;
            profile.report_publication_month(&mut report, publication_pin);
            let plan_revision = prepared.revision(&profile, graph_revision, publication.as_ref());
            let incarnation = incarnation.to_str().ok_or(INVALID)?;
            let db = Path::new(db);
            validate_private_database(db, uid)?;
            let store = SqliteTaskStore::open_read_only(db).map_err(|_| NATIVE)?;
            if let Some((_, pin)) = publication {
                pin.read_evidence(&store, incarnation, &mut report)?;
            } else {
                let evidence = store
                    .read_ordinary_window_inputs(
                        incarnation,
                        &plan_revision,
                        &profile.consumer,
                        &prepared.inputs,
                    )
                    .map_err(command_error)?;
                report["output_evidence"] = json!(evidence);
            }
            report["graph_revision"] = json!(graph_revision);
            report["plan_revision"] = json!(plan_revision);
            report["incarnation"] = json!(incarnation);
        }
        _ => return Err(INVALID),
    }
    Ok(report)
}

impl Profile {
    fn publication_pin(
        &self,
        publication: Option<&BoundPublication>,
    ) -> Result<Option<String>, Error> {
        let Some(month) = self.publication_month_start_local_seconds else {
            return Ok(None);
        };
        let Some((_, PublicationPin::TwoDay(pin))) = publication else {
            return Err(BINDING);
        };
        // Use only the validated output month, calendar and coordinates.
        // Slot bindings and invocation revision also commit to the exact
        // inputs, and are checked separately against the retained v3 plan.
        Ok(Some(blob_digest(&flow_model::identity::canonical(
            &json!({
                "format": "rustflow/ordinary-publication-month/v1",
                "month_start_local_seconds": month,
                "calendar_contract_id": pin.calendar_contract_id,
                "coordinates": pin
                    .days
                    .iter()
                    .map(|day| &day.slot.coordinate)
                    .chain([&pin.unpartitioned_slot.coordinate])
                    .collect::<Vec<_>>(),
            }),
            LIMITS,
        )?)))
    }

    fn report_publication_month(&self, report: &mut Value, pin: Option<String>) {
        if let Some(pin) = pin {
            report["publication_month_start_local_seconds"] =
                json!(self.publication_month_start_local_seconds);
            report["publication_pin"] = json!(pin);
        }
    }

    fn civil_window(&self) -> Result<(LocalWindow, &str, &str), Error> {
        match (self.week_start, self.preceding_months) {
            (Some(start), None) => {
                let scalar = self.version == 1
                    && self.selected_publication.is_none()
                    && self.publication_month_start_local_seconds.is_none();
                let publication = self.version == 3
                    && self.registered_source.is_some()
                    && self.publication_month_start_local_seconds.is_some();
                if !(scalar || publication)
                    || !matches!(
                        self.exact_input,
                        Some(MonthlyExactInput::Unpartitioned { .. })
                    )
                {
                    return Err(BINDING);
                }
                let week = LocalWindow::containing_week(start, self.anchor_local_seconds)?;
                if week.start() != self.anchor_local_seconds {
                    return Err(INVALID);
                }
                Ok((
                    week,
                    "week_start_local",
                    "rustflow/ordinary-weekly-window/v1",
                ))
            }
            (None, Some(preceding)) => {
                if self.publication_month_start_local_seconds.is_some() {
                    return Err(BINDING);
                }
                let month =
                    LocalWindow::containing(LocalGrain::Month, self.anchor_local_seconds, 0)?;
                if month.start() != self.anchor_local_seconds {
                    return Err(INVALID);
                }
                let civil = LocalWindow::containing(
                    LocalGrain::Month,
                    self.anchor_local_seconds,
                    preceding,
                )?;
                Ok((
                    civil,
                    "month_start_local",
                    "rustflow/ordinary-monthly-window/v1",
                ))
            }
            _ => Err(INVALID),
        }
    }

    fn verify_inputs(&self, plan: &Plan, expected: &BTreeMap<String, String>) -> Result<(), Error> {
        let sources: BTreeSet<_> = expected.values().collect();
        let pair = self
            .selected_mixed_publication
            .as_ref()
            .map(|s| (&s.civil.asset, &s.unpartitioned_asset))
            .or_else(|| {
                self.selected_two_day_publication
                    .as_ref()
                    .map(|s| (&s.civil.asset, &s.unpartitioned_asset))
            });
        let assets = if let Some((civil, sibling)) = pair {
            let mut pair = vec![civil.as_str(), sibling.as_str()];
            pair.sort_unstable();
            pair
        } else {
            self.selected_publication
                .iter()
                .map(|s| s.asset.as_str())
                .collect()
        };
        // In a sparse run an unselected member must not execute as a
        // disconnected ordinary task either. Reuse the closed-root check.
        let closed = !assets.is_empty() || self.registered_region_mapping.is_some();
        if plan.artifacts
            || plan.has_objects()
            || plan.has_named()
            || plan.has_deferral()
            || plan.placement.is_some()
            || plan.repair_source.is_some()
            || plan.requested_asset.is_some()
            || plan.requested_assets.is_some()
            || plan.completed_empty
            || plan.empty_asset.is_some()
            || plan.tasks.iter().any(|task| {
                task.retry.is_some()
                    || task.loss_policy.is_some()
                    || task.deadline_at_ms.is_some()
                    || task.trigger_rule.is_some()
                    || !task.after.is_empty()
                    || (if task.name == self.consumer {
                        task.assets.as_slice() != assets.as_slice()
                    } else {
                        !task.assets.is_empty()
                    })
                    || (closed
                        && (task.subsettable
                            || (task.name != self.consumer
                                && (!task.inputs.is_empty() || !sources.contains(&task.name)))))
            })
            || (closed && plan.tasks.len() != sources.len() + 1)
            || !plan
                .tasks
                .iter()
                .any(|task| task.name == self.consumer && &task.inputs == expected)
        {
            return Err(BINDING);
        }
        if plan.tasks.iter().any(|task| task.semantic_yield.is_some()) {
            return Err(BINDING);
        }
        Ok(())
    }

    fn prepare(&self) -> Result<Prepared, Error> {
        if !matches!(
            (
                self.version,
                &self.selected_publication,
                &self.selected_mixed_publication,
                &self.selected_two_day_publication,
            ),
            (1, _, None, None) | (2, None, Some(_), None) | (3, None, None, Some(_))
        ) || !identifier(&self.consumer)
            || self.members.len() > MAX_MEMBERS
            || self.members.iter().any(|row| {
                !identifier(&row.input)
                    || !identifier(&row.producer)
                    || row.producer == self.consumer
            })
            || self
                .members
                .iter()
                .map(|row| &row.producer)
                .collect::<BTreeSet<_>>()
                .len()
                != self.members.len()
        {
            return Err(INVALID);
        }
        let sparse = self.registered_region_mapping.is_some();
        // Sparse input is weekly-only. `civil_window` enforces the distinct
        // weekly v3 publication month; the selected input still takes the
        // same bounded registry/rename path and v1 window pin as scalar runs.
        if self
            .members
            .iter()
            .any(|row| row.region.is_some() != sparse)
            || (sparse
                && (!matches!(self.version, 1 | 3)
                    || self.selected_publication.is_some()
                    || self.week_start.is_none()))
        {
            return Err(BINDING);
        }
        if !sparse
            && !self
                .members
                .windows(2)
                .all(|w| w[0].utc_seconds < w[1].utc_seconds)
        {
            return Err(INVALID);
        }
        let mut budget = 128 * 1024usize;
        let mut charge = |units| {
            budget = budget.checked_sub(units).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        };
        let (civil, target_axis, pin_format) = self.civil_window()?;
        let (source, target, ordered, membership_revision, projection) = if sparse {
            let (source, projection) = sparse::read(self, &mut charge)?;
            let target = projection.target.clone();
            (
                source,
                target,
                self.members.iter().collect(),
                None,
                Some(projection),
            )
        } else {
            let (source, ordered, membership_revision) = self.scalar_source()?;
            let target = space(
                target_axis,
                [json!({"tag": "int", "decimal": self.anchor_local_seconds.to_string()})],
            )?;
            (source, target, ordered, membership_revision, None)
        };
        let time_axis = json!({
            "space_revision_id": source.id(), "axis": "utc_seconds", "tzif_hex": self.tzif_hex,
            "start_utc": self.horizon_start_utc.to_string(), "end_utc": self.horizon_end_utc.to_string(),
        });
        let calendar = TimeAxisFields::parse(&time_axis, LIMITS, &mut charge)?
            .compile_with_future_rules(&source, LIMITS, &mut charge)?;
        let intervals =
            calendar.resolve_local_window_unique_boundaries(civil, LIMITS, &mut charge)?;
        let selected = window::select(&source, "utc_seconds", &intervals, LIMITS, &mut charge)?;
        let relation = if let Some(projection) = &projection {
            projection.compose(&source, &selected, &mut charge)?
        } else {
            let pairs: Vec<_> = selected
                .member_indices()
                .iter()
                .map(|&index| (index, 0))
                .collect();
            MappingRelation::new(&source, &target, &pairs, LIMITS)?
        };
        let selected = inverse_with_meter(
            &relation,
            &PartitionSubset::new(&target, &[0], LIMITS)?,
            &source,
            &target,
            LIMITS,
            &mut charge,
        )?;
        if sparse && selected.member_indices().is_empty() {
            return Err(BINDING);
        }
        let relation_revision = relation_revision(&relation)?;
        let mut bindings = BTreeMap::new();
        let mut required = Vec::new();
        for &index in selected.member_indices() {
            let member = ordered[index];
            if self.week_start.is_some() {
                // Selection already proves interval membership. Verify
                // alignment in local time without merging the two fold slots.
                charge((intervals.len().ilog2() as usize + 1) * 16)?;
                let interval_index = intervals.partition_point(|i| i.end_utc <= member.utc_seconds);
                let offset = i64::from(intervals[interval_index].offset_seconds);
                if (member.utc_seconds.rem_euclid(3600) + offset).rem_euclid(3600) != 0 {
                    return Err(INVALID);
                }
            }
            if bindings
                .insert(member.input.clone(), member.producer.clone())
                .is_some()
            {
                return Err(BINDING);
            }
            let mut evidence = json!({"source_member": index, "utc_seconds": member.utc_seconds,
                "input": member.input, "producer": member.producer});
            if let Some(region) = &member.region {
                evidence["region"] = json!(region);
            }
            required.push(evidence);
        }
        let mut report = json!({
            "version": 1, "consumer": self.consumer, "execution_authorized": false,
            "calendar_contract_id": calendar.contract_id(), "source_digest": calendar.source_digest(),
            "window_start_local": civil.start(), "window_end_local": civil.end(), "utc_intervals": intervals,
            "source_space_revision": source.id(), "target_space_revision": target.id(),
            "time_axis_binding_id": content_id("partition_time_axis", &time_axis, LIMITS)?,
            "mapping_relation_revision": relation_revision,
            "required_inputs": required,
        });
        if let Some(membership_revision) = membership_revision {
            report["membership_revision"] = json!(membership_revision);
        }
        if let Some(projection) = projection {
            projection.report(&source, &mut report);
        }
        if let Some(week_start) = self.week_start {
            report["week_start"] = json!(week_start);
        }
        // Keep the original window pin stable when a separate input is added.
        let mut window_profile = serde_json::to_value(self).map_err(|_| INVALID)?;
        let fields = window_profile.as_object_mut().ok_or(INVALID)?;
        fields.remove("exact_input");
        if matches!(self.version, 2 | 3) {
            // Publication is independently bound by its versioned native envelope.
            // The selected input window is exactly the corresponding v1
            // projection, including the registered region binding if present.
            fields.remove("selected_mixed_publication");
            fields.remove("selected_two_day_publication");
            fields.remove("publication_month_start_local_seconds");
            fields.insert("version".into(), json!(1));
        }
        let window_pin = blob_digest(&flow_model::identity::canonical(
            &json!({
                "format": if sparse { "rustflow/ordinary-sparse-region-weekly-window/v1" } else { pin_format },
                "profile": window_profile, "selection": report,
            }),
            Limits {
                bytes: 96 * 1024,
                ..LIMITS
            },
        )?);
        report["window_pin"] = json!(window_pin);
        let exact_input_pin = self
            .exact_input
            .as_ref()
            .map(|exact| {
                let (input, producer) = exact.edge();
                if (matches!(exact, MonthlyExactInput::Unpartitioned { .. })
                    && self
                        .members
                        .iter()
                        .any(|member| member.input == input || member.producer == producer))
                    || bindings.insert(input.into(), producer.into()).is_some()
                {
                    return Err(BINDING);
                }
                let (pin, evidence) = exact.prepare(&self.consumer)?;
                required.push(json!(exact));
                report["required_inputs"] = json!(required);
                report["exact_input"] = evidence;
                report["exact_input_pin"] = json!(pin);
                Ok(pin)
            })
            .transpose()?;
        Ok(Prepared {
            window_pin,
            exact_input_pin,
            inputs: bindings,
            report,
        })
    }

    fn scalar_source(&self) -> Result<ScalarSource<'_>, Error> {
        // Native space members are ordered by canonical bytes (decimal text
        // for an int coordinate), rather than by UTC value.
        let indexed: BTreeMap<_, _> = self
            .members
            .iter()
            .map(|member| (member.utc_seconds.to_string(), member))
            .collect();
        let mut definition = space_definition(
            "utc_seconds",
            indexed
                .keys()
                .map(|decimal| json!({"tag": "int", "decimal": decimal})),
        );
        let membership = if let Some(registered) = &self.registered_source {
            let source = partition_registry::read_space(
                Path::new(&registered.registry),
                &registered.workspace_id,
                &registered.space_revision,
            )?;
            let Some(
                axis @ AxisDefinition::Dynamic {
                    membership_revision_id,
                },
            ) = source.axis_definitions.get("utc_seconds")
            else {
                return Err(BINDING);
            };
            definition
                .axis_definitions
                .insert("utc_seconds".into(), axis.clone());
            if definition != source {
                return Err(BINDING);
            }
            Some(membership_revision_id.clone())
        } else {
            None
        };
        Ok((
            pin_space(definition)?,
            indexed.into_values().collect(),
            membership,
        ))
    }
}

impl MonthlyExactInput {
    fn edge(&self) -> (&str, &str) {
        match self {
            Self::Partitioned {
                input, producer, ..
            }
            | Self::Unpartitioned {
                input, producer, ..
            } => (input, producer),
        }
    }

    fn prepare(&self, consumer: &str) -> Result<(String, Value), Error> {
        let (input, producer) = self.edge();
        if !identifier(input) || !identifier(producer) || producer == consumer {
            return Err(INVALID);
        }
        let evidence = match self {
            Self::Unpartitioned { .. } => json!({"binding": self}),
            Self::Partitioned {
                source_partition,
                target_partition,
                ..
            } => {
                if source_partition.is_empty() || target_partition.is_empty() {
                    return Err(INVALID);
                }
                let source = space(
                    "partition",
                    [json!({"tag": "text", "value": source_partition})],
                )?;
                let target = space(
                    "partition",
                    [json!({"tag": "text", "value": target_partition})],
                )?;
                let relation = MappingRelation::new(&source, &target, &[(0, 0)], LIMITS)?;
                json!({
                    "binding": self,
                    "source_space_revision": source.id(),
                    "target_space_revision": target.id(),
                    "mapping_relation_revision": relation_revision(&relation)?,
                })
            }
        };
        let pin = blob_digest(&flow_model::identity::canonical(
            &json!({
                "format": "rustflow/ordinary-exact-input/v1", "consumer": consumer, "selection": evidence,
            }),
            LIMITS,
        )?);
        Ok((pin, evidence))
    }
}

fn relation_revision(relation: &MappingRelation) -> Result<String, Error> {
    let value = serde_json::to_value(relation).map_err(|_| INVALID)?;
    content_id("partition_mapping", &value, LIMITS)
}

fn space(axis: &str, coordinates: impl IntoIterator<Item = Value>) -> Result<PinnedSpace, Error> {
    pin_space(space_definition(axis, coordinates))
}

fn space_definition(axis: &str, coordinates: impl IntoIterator<Item = Value>) -> PartitionSpace {
    let members = coordinates
        .into_iter()
        .map(|coordinate| BTreeMap::from([(axis.into(), coordinate)]))
        .collect();
    PartitionSpace {
        axes: vec![axis.into()],
        members,
        axis_definitions: BTreeMap::new(),
    }
}

fn pin_space(definition: PartitionSpace) -> Result<PinnedSpace, Error> {
    let record = AssetPayload::Partitions(definition).record(LIMITS)?;
    PinnedSpace::from_record(&record, LIMITS)
}
