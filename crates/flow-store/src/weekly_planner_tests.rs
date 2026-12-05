//! Read-only planner composition over genuine workspace records and completion
//! validation, with the shared fixture's controller-synthetic observations.
use super::*;
use flow_core::partition::{
    ports::{
        self, Domain, Evidence, InputBinding, InvocationPorts, MappingDomains, RegisteredRelation,
        Requirements,
    },
    weekly::{Endpoint, sparse_daily_to_weekly},
};
use flow_model::{
    native_task::InvocationId,
    partition::{PartitionSelection, PinnedSpace, time::ValidatedTimeAxis, window::WeekStart},
    workflow::partitions::ports::{
        AssetSlice, MappedPortInput, MaterializationPin, PortCut, TaskOwner, TaskPort,
    },
};
use std::collections::BTreeSet;

#[path = "backfill_selection.rs"]
mod backfill_selection;
#[cfg(target_os = "linux")]
pub(super) use backfill_selection::observe_backfill_runtime;
pub(super) use backfill_selection::{BACKFILL_SOURCE, Handoff, register_backfill};

pub(super) struct Weekly {
    backfill: Option<backfill_selection::Rules>,
    daily: String,
    daily_time: String,
    weekly: String,
    weekly_time: String,
    pub(super) mapping: String,
    pub(super) excluded: String,
}

#[test]
fn weekly_planner_joins_exact_workspace_materialization_at_the_original_cut() {
    genuine_fixture_mode(
        FixtureSettings {
            pure: false,
            value_len: 64,
            file_completion_abort: None,
            mapped: true,
            diagnostic_budget: None,
            completion_scope: false,
            task_candidate: true,
            cancellation_controls: false,
            sealing: false,
            guard_measurement: false,
            discovery: None,
            discovery_inputs: &[],
        },
        TASK_CANDIDATE_PROFILE,
        None,
        Some(PartitionPlannerFixture::Weekly),
    );
}

pub(super) fn fixture_tzif() -> String {
    // Sunday local midnight is 259200 UTC; the following Sunday starts at
    // 860400 UTC after the spring-forward. Only the first week has a member.
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for count in [0u32, 0, 0, 4, 2, 4] {
        raw.extend_from_slice(&count.to_be_bytes());
    }
    for time in [-86400i32, 266400, 2210000, 2300000] {
        raw.extend_from_slice(&time.to_be_bytes());
    }
    raw.extend_from_slice(&[0, 1, 0, 0]);
    for (offset, name) in [(0i32, 0), (3600, 2)] {
        raw.extend_from_slice(&offset.to_be_bytes());
        raw.extend_from_slice(&[0, name]);
    }
    raw.extend_from_slice(b"X\0Y\0");
    identity::hex(&raw)
}

pub(super) fn register(store: &mut Store<'_>, owner: &OwnerStamp) -> Weekly {
    let hex = fixture_tzif();
    let daily = asset_record(
        store,
        owner,
        300,
        "partition_space",
        object!({"axes":["day"],"members":[{"day":{"tag":"int","decimal":"428400"}}]}),
    );
    let weekly = asset_record(
        store,
        owner,
        301,
        "partition_space",
        object!({"axes":["week"],"members":[{"week":{"tag":"int","decimal":"259200"}},{"week":{"tag":"int","decimal":"860400"}}]}),
    );
    let daily_time = asset_record(
        store,
        owner,
        304,
        "partition_time_axis",
        object!({"space_revision_id":daily,"axis":"day","tzif_hex":hex,"start_utc":"-86400","end_utc":"2300000"}),
    );
    let weekly_time = asset_record(
        store,
        owner,
        305,
        "partition_time_axis",
        object!({"space_revision_id":weekly,"axis":"week","tzif_hex":hex,"start_utc":"-86400","end_utc":"2300000"}),
    );
    let relation = |pairs| object!({"source_space_revision_id":daily,"target_space_revision_id":weekly,"pairs":pairs});
    let mapping = asset_record(
        store,
        owner,
        302,
        "partition_mapping",
        relation(object!([[0, 0]])),
    );
    let excluded = asset_record(
        store,
        owner,
        303,
        "partition_mapping",
        relation(object!([])),
    );
    Weekly {
        backfill: None,
        daily,
        daily_time,
        weekly,
        weekly_time,
        mapping,
        excluded,
    }
}

impl Weekly {
    pub(super) fn assignments(&self) -> Value {
        let daily = object!({"space_revision_id":self.daily,"member_index":0,"time_axis_binding_id":self.daily_time});
        object!({"up":daily,"unused":daily,"down":{"space_revision_id":self.weekly,"member_index":0,"time_axis_binding_id":self.weekly_time}})
    }

    pub(super) fn check(
        &self,
        store: &mut Store<'_>,
        path: &std::path::Path,
        workflow: &str,
        completed: &Value,
        definition: &Value,
        environment: &Value,
    ) {
        let binding = match &self.backfill {
            Some(rules) => backfill_selection::register_coverage(
                store,
                path,
                definition,
                environment,
                &self.daily,
                rules,
            ),
            None => register_producer(
                store,
                definition,
                environment,
                &self.daily,
                object!({"day":{"tag":"int","decimal":"428400"}}),
            ),
        };
        let owner = &store.stamp();
        let command = completed["command"]["command_id"].as_str().unwrap();
        let p = store.profile;
        let before_acceptance = Snapshot::open(path, p).unwrap();
        let materialized = store
            .record_asset_materialization(
                owner,
                &event("command", 314),
                &binding,
                command,
                &object!({"tag":"map","entries":{}}),
            )
            .unwrap();
        let id = materialized["record"]["record_id"].as_str().unwrap();
        let original = Snapshot::open(path, p).unwrap();
        if let Some(rules) = &self.backfill {
            rules.check(
                self,
                store,
                path,
                [&before_acceptance, &original],
                (workflow, &binding, command, id),
            );
            return;
        }
        let plan = |reader: &Snapshot<'_>, relation: &str, anchor: Option<&Value>| {
            plan_week(reader, workflow, relation, anchor, &binding, id)
        };
        // Task success alone is visible at the older cut; materialization is not.
        assert!(
            before_acceptance
                .task_completion(command)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            plan(&before_acceptance, &self.mapping, None),
            Ok(Observed::Missing)
        );
        let accepted = Observed::Accepted(MaterializationPin::new(command, id).unwrap());
        assert_eq!(plan(&original, &self.mapping, None), Ok(accepted.clone()));
        let mut empty = self.assignments()["down"].clone();
        empty["member_index"] = 1.into();
        assert_eq!(
            plan(&original, &self.mapping, Some(&empty)),
            Ok(Observed::Empty)
        );
        assert_eq!(
            plan(&original, &self.excluded, None),
            Err(Error("WEEKLY_RELATION_MISMATCH"))
        );
        let mut unpinned = self.assignments()["down"].clone();
        unpinned
            .as_object_mut()
            .unwrap()
            .remove("time_axis_binding_id");
        assert_eq!(
            plan(&original, &self.mapping, Some(&unpinned)),
            Err(Error("WEEKLY_TIME_SELECTION_MISSING"))
        );

        // A newly registered membership cannot change the original cut,
        // even though member index 0 and its UTC value are unchanged.
        let replacement = asset_record(
            store,
            owner,
            315,
            "partition_space",
            object!({"axes":["week"],"members":[{"week":{"tag":"int","decimal":"259200"}}]}),
        );
        let mut changed = self.assignments()["down"].clone();
        changed["space_revision_id"] = replacement.into();
        assert_eq!(
            plan(&original, &self.mapping, Some(&changed)),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        assert_eq!(
            plan(
                &Snapshot::open(path, p).unwrap(),
                &self.mapping,
                Some(&changed)
            ),
            Err(Error("TIME_AXIS_SELECTION_MISMATCH"))
        );
        assert_eq!(plan(&original, &self.mapping, None), Ok(accepted));
        assert_eq!(original.connection.total_changes(), 0);
    }
}

pub(super) fn register_producer(
    store: &mut Store<'_>,
    definition: &Value,
    environment: &Value,
    space: &str,
    values: Value,
) -> String {
    let owner = &store.stamp();
    let scope = object!({"name":["fixture"],"account_scope":"local","resource_scope":"fixture"});
    let key = asset_record(
        store,
        owner,
        310,
        "asset_key",
        object!({"namespace":"fixture","path":["source"]}),
    );
    let asset = asset_record(
        store,
        owner,
        311,
        "asset_definition",
        object!({"asset_key_id":key,"revision":"1","kind":"MANAGED","description":"","owners":[],"tags":{},"partition_space_id":space,"inputs":[],"producer_names":["fixture"],"check_contract_ids":[],"automation_policy_id":null,"publication_scope":["fixture"]}),
    );
    let producer = asset_record(
        store,
        owner,
        312,
        "producer_binding",
        object!({"producer_name":"fixture","definition_id":definition["record_id"],"environment_id":environment["record_id"],"scope":scope,"outputs":[{"asset_key_id":key,"asset_definition_id":asset,"output":{"task_path":"up","output_name":"other"}}],
        "subset_capability":"TASK_ANCESTOR_CLOSED","execution_task_paths":["down","unused","up"],
        "execution_footprint":[{"task_path":"down","output_name":"result"},{"task_path":"unused","output_name":"other"},{"task_path":"unused","output_name":"result"},{"task_path":"up","output_name":"other"},{"task_path":"up","output_name":"result"}],"effect_scope_ids":[],"unscoped_effects":true}),
    );
    asset_record(
        store,
        owner,
        313,
        "asset_binding",
        object!({"asset_key_id":key,"asset_definition_id":asset,"scope":scope,"partition":{"space_revision_id":space,"values":values},"target":{"kind":"PRODUCED","producer_binding_id":producer,"output":{"task_path":"up","output_name":"other"}}}),
    )
}

pub(super) fn read_workflow(
    reader: &Snapshot<'_>,
    owner: &OwnerStamp,
    workflow: &str,
) -> Result<(WorkflowInitialView, read_operation::ReadValue), Error> {
    let c = &reader.connection;
    let p = reader.profile;
    let initial = workflows::initial(c, p, workflow)?.ok_or(Error("PLANNER_WORKFLOW_MISSING"))?;
    let born: i64 = initial["committed_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    if born > reader.cut {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    let id = initial["construction"]["definition"]["record_id"]
        .as_str()
        .unwrap();
    let definition = context_records::read(
        c,
        p,
        owner,
        reader.cut,
        id,
        context_records::Kind::Definition,
    )?;
    Ok((initial, definition))
}

/// The Definition identifies the DATA edge. Registered producer provenance
/// separately establishes the managed asset associated with that exact port.
pub(super) fn read_asset_key(
    reader: &Snapshot<'_>,
    binding: &str,
    upstream: &TaskPort,
) -> Result<String, Error> {
    let binding = reader.asset_record(binding)?;
    let binding = &binding["record"]["payload"];
    let target = &binding["target"];
    if target["kind"] != "PRODUCED"
        || target["output"]["task_path"] != upstream.owner().task_path()
        || target["output"]["output_name"] != upstream.name()
    {
        return Err(Error("PLANNER_ASSET_BINDING_MISMATCH"));
    }
    let producer = reader.asset_record(target["producer_binding_id"].as_str().unwrap())?;
    if producer["record"]["payload"]["definition_id"] != upstream.owner().definition_id() {
        return Err(Error("PLANNER_ASSET_BINDING_MISMATCH"));
    }
    Ok(binding["asset_key_id"].as_str().unwrap().to_owned())
}

#[derive(Debug, PartialEq, Eq, Clone)]
enum Observed {
    Accepted(MaterializationPin),
    Missing,
    Empty,
}

fn plan_week(
    reader: &Snapshot<'_>,
    workflow: &str,
    mapping: &str,
    alternate_anchor: Option<&Value>,
    asset_binding: &str,
    materialization: &str,
) -> Result<Observed, Error> {
    with_week_plan(
        reader,
        workflow,
        mapping,
        alternate_anchor,
        asset_binding,
        |port, slice, days| {
            read_acceptance(reader, materialization, asset_binding, port, slice, days)
        },
        |plan, _, _, _| match &plan.inputs()[0][0].requirements {
            Requirements::Required(required) => match required.as_slice() {
                [(_, Evidence::Accepted(pin))] => Ok(Observed::Accepted(pin.clone())),
                [(_, Evidence::Missing)] => Ok(Observed::Missing),
                _ => panic!("unexpected weekly requirements: {required:?}"),
            },
            Requirements::NoDependencies => Ok(Observed::Empty),
        },
    )
}

fn with_week_plan<T>(
    reader: &Snapshot<'_>,
    workflow: &str,
    mapping: &str,
    alternate_anchor: Option<&Value>,
    asset_binding: &str,
    mut lookup: impl FnMut(
        &TaskPort,
        &AssetSlice,
        &PinnedSpace,
    ) -> Result<Option<MaterializationPin>, Error>,
    consume: impl FnOnce(
        &ports::PortPlan<'_>,
        &WorkflowInitialView,
        PortCut<'_>,
        &PinnedSpace,
    ) -> Result<T, Error>,
) -> Result<T, Error> {
    let operation = reader.read_operation()?;
    let result = (|| {
        let p = reader.profile;
        let c = &reader.connection;
        let header = reader.summary_fields()?;
        let owner = OwnerStamp {
            incarnation: header["incarnation"].as_str().unwrap().to_owned(),
            generation: header["generation"].as_str().unwrap().parse().unwrap(),
        };
        let cut = PortCut {
            namespace: header["workspace_id"].as_str().unwrap(),
            sequence: reader.cut.try_into().unwrap(),
        };
        let (initial, definition) = read_workflow(reader, &owner, workflow)?;
        let definition_id = definition["record_id"].as_str().unwrap();
        let tasks = definition["payload"]["tasks"].as_array().unwrap();
        let consumer = tasks.iter().find(|t| t["path"] == "down").unwrap();
        let edge = &consumer["bindings"]["x"];
        if edge
            != &object!({"kind":"output","task_path":"up","output_name":"other","mapping_relation_id":mapping})
        {
            return Err(Error("WEEKLY_RELATION_MISMATCH"));
        }
        let upstream = TaskPort::asset_output(
            &TaskOwner::new(definition_id, "up", p.limits)?,
            "other",
            p.limits,
        )?;
        let owner_task = TaskOwner::new(definition_id, "down", p.limits)?;
        let input = TaskPort::input(&owner_task, "x", p.limits)?;
        let asset_key = read_asset_key(reader, asset_binding, &upstream)?;
        let assignments = &initial["command"]["arguments"]["task_partitions"];
        let source = &assignments["up"];
        let anchor = alternate_anchor.unwrap_or(&assignments["down"]);
        let anchors = [PartitionSelection::parse(anchor, p.limits)?];
        let mut charge = |n| read_operation::step(c, n);
        let load = |selection: &Value| {
            let selected = PartitionSelection::parse(selection, p.limits)?;
            let binding_id = selected
                .time_axis_binding_id()
                .ok_or(Error("WEEKLY_TIME_SELECTION_MISSING"))?;
            let bound = partition_domains::resolve(
                c,
                p,
                &owner,
                reader.cut,
                &object!({"arguments":{"partition":selection}}),
            )?
            .ok_or(Error("WEEKLY_SELECTION_MISSING"))?;
            let space = reader.asset_record(selected.space_revision_id())?;
            let binding = reader.asset_record(binding_id)?;
            Ok::<_, Error>((
                bound,
                PinnedSpace::from_record(&space["record"], p.limits)?,
                ValidatedTimeAxis::from_record(&binding["record"], p.limits)?,
            ))
        };
        let (day_bound, days, day_time) = load(source)?;
        let (week_bound, weeks, week_time) = load(anchor)?;
        let record = reader.asset_record(mapping)?;
        // Read the scalar birth only after Snapshot authenticated the record,
        // its registration fact/receipt and referenced closure at this cut.
        let registered_at: i64 = c
            .query_row(
                "SELECT created_sequence FROM records WHERE record_id=?1",
                [mapping],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        let planner_limits = flow_model::Limits {
            bytes: p.limits.bytes.min(8192),
            nodes: p.limits.nodes.min(512),
            ..p.limits
        };
        let derived = sparse_daily_to_weekly(
            Endpoint {
                space: &days,
                time: day_time.fields(),
            },
            Endpoint {
                space: &weeks,
                time: week_time.fields(),
            },
            WeekStart::Sunday,
            planner_limits,
            &mut charge,
        )?;
        if serde_json::to_value(&derived).unwrap() != record["record"]["payload"] {
            return Err(Error("WEEKLY_RELATION_DERIVATION_MISMATCH"));
        }
        let mapped = ports::select_mapped(
            MappedPortInput {
                input: &input,
                upstream: &upstream,
                relation_revision: mapping,
                anchors: &anchors,
            },
            MappingDomains {
                source_asset_key_id: &asset_key,
                source: Domain {
                    space: &days,
                    time: day_bound.time_axis(),
                },
                target: Domain {
                    space: &weeks,
                    time: week_bound.time_axis(),
                },
            },
            RegisteredRelation {
                namespace: cut.namespace,
                record: &record["record"],
                registered_at: registered_at
                    .try_into()
                    .map_err(|_| Error("CORRUPT_STORE"))?,
            },
            cut,
            planner_limits,
            &mut charge,
        )?;
        let invocation = InvocationId {
            run: initial["records"]["run"]["record_id"]
                .as_str()
                .unwrap()
                .to_owned(),
            revision: definition_id.to_owned(),
            task: "down".into(),
        };
        let bindings = [InputBinding {
            input: &input,
            upstream: &upstream,
            selection: ports::Selection::Mapped(&mapped),
        }];
        let batch = [InvocationPorts {
            invocation: &invocation,
            owner: &owner_task,
            inputs: &bindings,
            outputs: &[],
        }];
        let plan = ports::plan(
            &batch,
            &BTreeSet::from([upstream.clone()]),
            cut,
            3 + backfill_selection::MAX_REQUESTED,
            &mut |requested, port, slice| {
                assert_eq!(requested, cut);
                assert_eq!(port, &upstream);
                lookup(port, slice, &days)
            },
        )?;
        consume(&plan, &initial, cut, &days)
    })();
    operation.finish(&reader.connection, result)
}

pub(super) fn read_acceptance(
    reader: &Snapshot<'_>,
    id: &str,
    binding: &str,
    port: &TaskPort,
    slice: &AssetSlice,
    days: &PinnedSpace,
) -> Result<Option<MaterializationPin>, Error> {
    let record = match reader.asset_record(id) {
        Ok(record) => record,
        // No fallback to the visible successful task or to a different slice.
        Err(Error("CONTEXT_NOT_AT_CUT" | "ASSET_RECORD_NOT_FOUND")) => return Ok(None),
        Err(error) => return Err(error),
    };
    let materialized = &record["record"]["payload"];
    let command = materialized["producer_command_id"].as_str().unwrap();
    let completion = reader
        .task_completion(command)?
        .ok_or(Error("WEEKLY_COMPLETION_MISSING"))?;
    let selection = slice
        .partition()
        .ok_or(Error("WEEKLY_TIME_SELECTION_MISSING"))?;
    let retained = completion["command"]["arguments"]
        .get("partition")
        .ok_or(Error("WEEKLY_TIME_SELECTION_MISSING"))?;
    let retained = PartitionSelection::parse(retained, reader.profile.limits)?;
    if retained.time_axis_binding_id().is_none() {
        return Err(Error("WEEKLY_TIME_SELECTION_MISSING"));
    }
    if selection != &retained
        || materialized["asset_key_id"] != slice.asset_key_id()
        || materialized["asset_binding_id"] != binding
        || materialized["definition_id"] != port.owner().definition_id()
        || materialized["partition"]
            != object!({"space_revision_id":days.id(),"values":selection.member(days)?})
        || completion["command"]["arguments"]["task_path"] != port.owner().task_path()
        || completion["outputs"][port.name()]["result"]["record_id"] != materialized["result_id"]
    {
        return Err(Error("WEEKLY_ACCEPTANCE_MISMATCH"));
    }
    Ok(Some(MaterializationPin::new(command, id)?))
}
