//! Owner-pinned monthly selection over the stock ordinary SQLite DAG.
use super::Plan;
use crate::{
    partition_registry,
    private_operator_config::{read_private_config, validate_private_database},
    runner::wire::{
        BoundWindow, MonthlyExactInput, MonthlyWindowProfile as Profile, identifier,
        monthly_window_revision,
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
    local_preview::MAX_TASKS,
    mapped_window_sink::{
        MappedWindowMixedSink, MappedWindowSink, MappedWindowSinkEvidence, MappedWindowSinkPin,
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
const MAX_MEMBERS: usize = MAX_TASKS as usize - 1;

struct Prepared {
    window_pin: String,
    exact_input_pin: Option<String>,
    inputs: BTreeMap<String, String>,
    report: Value,
}

pub(in crate::runner) enum Publication {
    Single(MappedWindowSink),
    Mixed(MappedWindowMixedSink),
}

type BoundPublication = (Publication, MappedWindowSinkPin);

fn check_exact_pin(expected: Option<&str>, args: &[OsString]) -> Result<(), Error> {
    match (expected, args) {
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
            || prepared.revision(&graph_revision, publication.as_ref()) != self.plan_revision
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
        let Some(selection) = profile
            .selected_publication
            .as_ref()
            .or(mixed.map(|s| &s.civil))
        else {
            return Ok(None);
        };
        if profile.registered_source.is_some()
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
            anchor_local_seconds: profile.anchor_local_seconds,
            day_start_local_seconds: selection.day_start_local_seconds,
            tzif_hex: profile.tzif_hex.clone(),
            horizon_start_utc: profile.horizon_start_utc,
            horizon_end_utc: profile.horizon_end_utc,
        };
        Ok(Some(if let Some(mixed) = mixed {
            let request = MappedWindowMixedSink {
                civil: request,
                unpartitioned_asset: mixed.unpartitioned_asset.clone(),
            };
            let pin = request.requested_pin().map_err(command_error)?;
            (Publication::Mixed(request), pin)
        } else {
            let pin = request.requested_pin().map_err(command_error)?;
            (Publication::Single(request), pin)
        }))
    }

    fn revision(&self, graph_revision: &str, publication: Option<&BoundPublication>) -> String {
        publication.map_or_else(
            || {
                monthly_window_revision(
                    graph_revision,
                    &self.window_pin,
                    self.exact_input_pin.as_deref(),
                )
            },
            |(_, pin)| pin.invocation.revision.clone(),
        )
    }
}

fn command_error(error: CommandError) -> Error {
    match error {
        CommandError::Rejected(_) => BINDING,
        _ => NATIVE,
    }
}

pub(in crate::runner) fn add_publication_evidence(
    report: &mut Value,
    evidence: &MappedWindowSinkEvidence,
) {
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
            let plan_revision = prepared.revision(&graph_revision, publication.as_ref());
            match (verb, operands) {
                ("bind-window", []) => {}
                ("run-window", [expected_pin, expected_revision, exact_pin @ ..])
                    if expected_pin.to_str() == Some(window_pin)
                        && expected_revision.to_str() == Some(&plan_revision) =>
                {
                    check_exact_pin(exact_input_pin.as_deref(), exact_pin)?;
                    return Ok(json!(BoundWindow {
                        profile,
                        window_pin: window_pin.clone(),
                        exact_input_pin: exact_input_pin.clone(),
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
            if let Some((_, pin)) = publication {
                report["requested_coverage"] = requested_coverage(&pin);
                if pin.mixed.is_some() {
                    report["version"] = json!(2);
                }
            }
        }
        (
            "inspect-window",
            [
                db,
                expected_pin,
                graph_revision,
                incarnation,
                exact_pin @ ..,
            ],
        ) => {
            if expected_pin.to_str() != Some(window_pin) {
                return Err(BINDING);
            }
            check_exact_pin(exact_input_pin.as_deref(), exact_pin)?;
            let graph_revision = graph_revision
                .to_str()
                .filter(|v| valid_digest(v))
                .ok_or(INVALID)?;
            let publication = prepared.publication(&profile, graph_revision)?;
            let plan_revision = prepared.revision(graph_revision, publication.as_ref());
            let incarnation = incarnation.to_str().ok_or(INVALID)?;
            let db = Path::new(db);
            validate_private_database(db, uid)?;
            let store = SqliteTaskStore::open_read_only(db).map_err(|_| NATIVE)?;
            if let Some((_, pin)) = publication {
                let evidence = store
                    .read_mapped_window_sink_evidence(incarnation, &plan_revision)
                    .map_err(command_error)?;
                if evidence.requested_coverage != pin {
                    return Err(BINDING);
                }
                add_publication_evidence(&mut report, &evidence);
                if pin.mixed.is_some() {
                    report["version"] = json!(2);
                }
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
    fn verify_inputs(&self, plan: &Plan, expected: &BTreeMap<String, String>) -> Result<(), Error> {
        let sources: BTreeSet<_> = expected.values().collect();
        let assets = if let Some(mixed) = &self.selected_mixed_publication {
            let mut pair = vec![
                mixed.civil.asset.as_str(),
                mixed.unpartitioned_asset.as_str(),
            ];
            pair.sort_unstable();
            pair
        } else {
            self.selected_publication
                .iter()
                .map(|s| s.asset.as_str())
                .collect()
        };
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
                    || (!assets.is_empty()
                        && (task.subsettable
                            || (task.name != self.consumer
                                && (!task.inputs.is_empty() || !sources.contains(&task.name)))))
            })
            || (!assets.is_empty() && plan.tasks.len() != sources.len() + 1)
            || !plan
                .tasks
                .iter()
                .any(|task| task.name == self.consumer && &task.inputs == expected)
        {
            return Err(BINDING);
        }
        #[cfg(feature = "sqlite-semantic-yield-candidate")]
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
                &self.selected_mixed_publication
            ),
            (1, _, None) | (2, None, Some(_))
        ) || !identifier(&self.consumer)
            || self.members.len() > MAX_MEMBERS
            || !self
                .members
                .windows(2)
                .all(|w| w[0].utc_seconds < w[1].utc_seconds)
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
        let mut budget = 128 * 1024usize;
        let mut charge = |units| {
            budget = budget.checked_sub(units).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        };
        let month = LocalWindow::containing(LocalGrain::Month, self.anchor_local_seconds, 0)?;
        if month.start() != self.anchor_local_seconds {
            return Err(INVALID);
        }
        let civil = LocalWindow::containing(
            LocalGrain::Month,
            self.anchor_local_seconds,
            self.preceding_months,
        )?;
        // Native space members are ordered by canonical bytes (decimal text
        // for an int coordinate), rather than by UTC value.
        let indexed: BTreeMap<_, _> = self
            .members
            .iter()
            .map(|member| (member.utc_seconds.to_string(), member))
            .collect();
        let mut source_definition = space_definition(
            "utc_seconds",
            indexed
                .keys()
                .map(|decimal| json!({"tag": "int", "decimal": decimal})),
        );
        let membership_revision = if let Some(registered) = &self.registered_source {
            let source = partition_registry::read_space(
                Path::new(&registered.registry),
                &registered.workspace_id,
                &registered.space_revision,
            )?;
            let Some(AxisDefinition::Dynamic {
                membership_revision_id,
            }) = source.axis_definitions.get("utc_seconds")
            else {
                return Err(BINDING);
            };
            let membership_revision_id = membership_revision_id.clone();
            source_definition.axis_definitions.insert(
                "utc_seconds".into(),
                AxisDefinition::Dynamic {
                    membership_revision_id: membership_revision_id.clone(),
                },
            );
            if source_definition != source {
                return Err(BINDING);
            }
            Some(membership_revision_id)
        } else {
            None
        };
        let source = pin_space(source_definition)?;
        let target = space(
            "month_start_local",
            [json!({"tag": "int", "decimal": month.start().to_string()})],
        )?;
        let time_axis = json!({
            "space_revision_id": source.id(), "axis": "utc_seconds", "tzif_hex": self.tzif_hex,
            "start_utc": self.horizon_start_utc.to_string(), "end_utc": self.horizon_end_utc.to_string(),
        });
        let calendar = TimeAxisFields::parse(&time_axis, LIMITS, &mut charge)?
            .compile_with_future_rules(&source, LIMITS, &mut charge)?;
        let intervals =
            calendar.resolve_local_window_unique_boundaries(civil, LIMITS, &mut charge)?;
        let selected = window::select(&source, "utc_seconds", &intervals, LIMITS, &mut charge)?;
        let pairs: Vec<_> = selected
            .member_indices()
            .iter()
            .map(|&index| (index, 0))
            .collect();
        let relation = MappingRelation::new(&source, &target, &pairs, LIMITS)?;
        let selected = inverse_with_meter(
            &relation,
            &PartitionSubset::new(&target, &[0], LIMITS)?,
            &source,
            &target,
            LIMITS,
            &mut charge,
        )?;
        let relation_revision = relation_revision(&relation)?;
        let ordered: Vec<_> = indexed.values().collect();
        let mut bindings = BTreeMap::new();
        let mut required = Vec::new();
        for &index in selected.member_indices() {
            let member = ordered[index];
            if bindings
                .insert(member.input.clone(), member.producer.clone())
                .is_some()
            {
                return Err(BINDING);
            }
            required.push(
                json!({"source_member": index, "utc_seconds": member.utc_seconds,
                "input": member.input, "producer": member.producer}),
            );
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
        // Keep the original window pin stable when a separate input is added.
        let mut window_profile = serde_json::to_value(self).map_err(|_| INVALID)?;
        let fields = window_profile.as_object_mut().ok_or(INVALID)?;
        fields.remove("exact_input");
        if self.version == 2 {
            // Publication is independently bound by its v2 native envelope.
            // The selected input window is exactly the v1 scalar projection.
            fields.remove("selected_mixed_publication");
            fields.insert("version".into(), json!(1));
        }
        let window_pin = blob_digest(&flow_model::identity::canonical(
            &json!({
                "format": "rustflow/ordinary-monthly-window/v1", "profile": window_profile, "selection": report,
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
