//! Bounded S11 composition; no dispatch, schema, or mapping grammar change.
use super::{
    weekly_planner_tests::{
        fixture_tzif, read_acceptance, read_asset_key, read_workflow, register_producer,
    },
    *,
};
use flow_core::partition::{
    compose_with_meter,
    ports::{self, Domain, InputBinding, InvocationPorts, MappingDomains, RegisteredRelation},
};
use flow_model::{
    asset::AssetPayload,
    native_task::InvocationId,
    partition::{MappingRelation, PartitionSelection, PinnedSpace, time::utc_value},
    workflow::partitions::ports::{
        MappedPortInput, MaterializationPin, PortCut, TaskOwner, TaskPort,
    },
};
use std::collections::{BTreeMap, BTreeSet};

const SOURCE: [(i64, &str); 5] = [
    (259200, "a-east"),
    (262800, "b-west"),
    (270000, "a-east"),
    (342000, "a-east"),
    (345600, "b-west"),
];
const MIDDLE: [(i64, &str); 4] = [
    (259200, "a-east"),
    (259200, "b-west"),
    (259200, "c-north"),
    (342000, "b-west"),
];
const TARGET: [(i64, &str); 4] = [
    (259200, "east"),
    (259200, "north"),
    (259200, "west"),
    (342000, "west"),
];

pub(super) struct Sparse {
    hours: String,
    hours_time: String,
    raw_days: String,
    days: String,
    days_time: String,
    regions: String,
    rename: String,
    pub(super) mapping: String,
    pub(super) excluded: String,
}

#[test]
fn sparse_port_planner_reads_exact_date_region_pins_at_the_original_cut() {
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
        Some(PartitionPlannerFixture::SparseRegions),
    );
}

fn text(value: &str) -> Value {
    object!({"tag":"text","value":value})
}

fn coordinate((date, region): (i64, &str)) -> Value {
    object!({"date":{"tag":"int","decimal":date.to_string()},"region":text(region)})
}

fn space(rows: &[(i64, &str)], regions: Option<&str>) -> Value {
    let mut payload = object!({"axes":["date","region"],
        "members":rows.iter().copied().map(coordinate).collect::<Vec<_>>()});
    if let Some(revision) = regions {
        payload["axis_definitions"] =
            object!({"region":{"kind":"DYNAMIC","membership_revision_id":revision}});
    }
    payload
}

fn time_axis(space: &str) -> Value {
    object!({"space_revision_id":space,"axis":"date","tzif_hex":fixture_tzif(),
        "start_utc":"-86400","end_utc":"2300000"})
}

fn membership(previous: Option<&str>, active: &[&str]) -> Value {
    object!({"axis":"region","value_type":"TEXT","previous_revision_id":previous,
        "active_values":active.iter().map(|name| text(name)).collect::<Vec<_>>(),"retired_values":[]})
}

pub(super) fn register(store: &mut Store<'_>, owner: &OwnerStamp) -> Sparse {
    let mut add = |n, kind, payload| asset_record(store, owner, n, kind, payload);
    let regions = add(
        320,
        "partition_membership",
        membership(None, &["a-east", "b-west"]),
    );
    let hours = add(321, "partition_space", space(&SOURCE, Some(&regions)));
    let raw_days = add(322, "partition_space", space(&MIDDLE, None));
    let days = add(323, "partition_space", space(&TARGET, None));
    let hours_time = add(324, "partition_time_axis", time_axis(&hours));
    let days_time = add(325, "partition_time_axis", time_axis(&days));
    let rename = add(
        326,
        "partition_mapping",
        object!({"source_space_revision_id":raw_days,"target_space_revision_id":days,
            "pairs":[[0,0],[1,2],[2,1],[3,3]]}),
    );
    // Author's explicit finite lowering. The planner independently verifies it
    // using the registered window subsets and rename before reading evidence.
    let mapping = add(
        327,
        "partition_mapping",
        object!({"source_space_revision_id":hours,"target_space_revision_id":days,
            "pairs":[[0,0],[1,2],[2,0],[4,3]]}),
    );
    let excluded = add(
        328,
        "partition_mapping",
        object!({"source_space_revision_id":hours,"target_space_revision_id":days,"pairs":[]}),
    );
    Sparse {
        hours,
        hours_time,
        raw_days,
        days,
        days_time,
        regions,
        rename,
        mapping,
        excluded,
    }
}

fn selection(space: &str, time: &str, index: usize) -> Value {
    object!({"space_revision_id":space,"member_index":index,"time_axis_binding_id":time})
}

fn day_window(reader: &Snapshot<'_>, binding: &str, local: i64) -> Result<Value, Error> {
    reader.partition_time_window(&object!({"axis_binding_id":binding,"grain":"DAY",
        "anchor_local_seconds":local.to_string(),"preceding_grains":"0"}))
}

impl Sparse {
    pub(super) fn assignments(&self) -> Value {
        let hour = selection(&self.hours, &self.hours_time, 0);
        object!({"up":hour,"unused":hour,"down":selection(&self.days,&self.days_time,0)})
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
        let binding = register_producer(
            store,
            definition,
            environment,
            &self.hours,
            coordinate(SOURCE[0]),
        );
        let owner = store.stamp();
        let profile = store.profile;
        let command = completed["command"]["command_id"].as_str().unwrap();
        let before_acceptance = Snapshot::open(path, profile).unwrap();
        let materialized = store
            .record_asset_materialization(
                &owner,
                &event("command", 314),
                &binding,
                command,
                &object!({"tag":"map","entries":{}}),
            )
            .unwrap();
        let id = materialized["record"]["record_id"].as_str().unwrap();
        let original = Snapshot::open(path, profile).unwrap();
        let plan = |snapshot| self.read_plan(snapshot, workflow, &binding, id);
        let retained = plan(&original).unwrap();
        let readback = flow_model::json::parse(&retained, profile.limits).unwrap();
        assert_eq!(readback["cut"], original.cut.to_string());
        assert_eq!(
            readback["namespace"],
            original.summary_fields().unwrap()["workspace_id"]
        );
        let inputs = &readback["invocations"][0]["asset_inputs"];
        assert_eq!(inputs.as_array().unwrap().len(), 2);
        let asset = materialized["record"]["payload"]["asset_key_id"]
            .as_str()
            .unwrap();
        let slices = object!([0, 2, 4].map(|index| object!({
            "slice":{"asset_key_id":asset,"partition":selection(&self.hours,&self.hours_time,index)},
            "evidence":if index == 0 {
                object!({"state":"accepted","pin":MaterializationPin::new(command,id).unwrap()})
            } else {
                object!({"state":"missing"})
            }
        })));
        assert_eq!(inputs[0]["port"]["name"], "x");
        assert_eq!(inputs[0]["upstream"]["name"], "other");
        assert_eq!(inputs[0]["mapping"]["relation_revision"], self.mapping);
        assert_eq!(
            inputs[0]["mapping"]["source"]["time"]["axis_binding_id"],
            self.hours_time
        );
        assert_eq!(
            inputs[0]["mapping"]["target"]["time"]["axis_binding_id"],
            self.days_time
        );
        assert_eq!(
            inputs[0]["mapping"]["anchors"],
            object!([
                selection(&self.days, &self.days_time, 3),
                selection(&self.days, &self.days_time, 0)
            ])
        );
        assert_eq!(
            inputs[0]["selection"],
            object!({"state":"required","slices":slices})
        );
        assert_eq!(inputs[1]["port"]["name"], "y");
        assert_eq!(
            inputs[1]["mapping"]["anchors"],
            object!([selection(&self.days, &self.days_time, 1)])
        );
        assert_eq!(inputs[1]["selection"], object!({"state":"no_dependencies"}));
        let before =
            flow_model::json::parse(&plan(&before_acceptance).unwrap(), profile.limits).unwrap();
        assert!(
            before_acceptance
                .task_completion(command)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            before["invocations"][0]["asset_inputs"][0]["selection"]["slices"][0]["evidence"],
            object!({"state":"missing"})
        );

        // Commit discovery after capturing the cut, while the read handle
        // stays open. The candidate would populate y's previously empty day.
        let successor = asset_record(
            store,
            &owner,
            329,
            "partition_membership",
            membership(Some(&self.regions), &["a-east", "b-west", "c-north"]),
        );
        let mut expanded = SOURCE.to_vec();
        expanded.insert(3, (273600, "c-north"));
        let new_space = asset_record(
            store,
            &owner,
            330,
            "partition_space",
            space(&expanded, Some(&successor)),
        );
        let new_time = asset_record(
            store,
            &owner,
            331,
            "partition_time_axis",
            time_axis(&new_space),
        );
        assert_eq!(
            original.asset_record(&successor),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        assert_eq!(
            day_window(&original, &new_time, 259200),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        let fresh = Snapshot::open(path, profile).unwrap();
        let fresh_window = day_window(&fresh, &new_time, 259200).unwrap();
        assert_eq!(
            fresh_window["subset"]["member_indices"],
            object!([0, 1, 2, 3])
        );
        let fresh_space = fresh.asset_record(&new_space).unwrap();
        assert_eq!(
            fresh_space["record"]["payload"]["members"][3],
            coordinate((273600, "c-north"))
        );
        assert_eq!(plan(&original).unwrap(), retained);
        let at_new_cut = flow_model::json::parse(&plan(&fresh).unwrap(), profile.limits).unwrap();
        assert_eq!(at_new_cut["cut"], fresh.cut.to_string());
        // Even a fresh evidence cut doesn't substitute new membership for
        // the explicitly retained workflow and mapping endpoints.
        assert_eq!(at_new_cut["invocations"], readback["invocations"]);
        assert_eq!(original.connection.total_changes(), 0);
    }

    fn derive(
        &self,
        reader: &Snapshot<'_>,
        hours: &PinnedSpace,
        middle: &PinnedSpace,
        days: &PinnedSpace,
        limits: flow_model::Limits,
    ) -> Result<MappingRelation, Error> {
        let mut charge = |n| read_operation::step(&reader.connection, n);
        let rename = reader.asset_record(&self.rename)?;
        let AssetPayload::Mapping(rename) =
            flow_model::asset::parse_record(&rename["record"], limits)?
        else {
            return Err(Error("INVALID_PARTITION_MAPPING"));
        };
        let rename = rename.resolve(middle, days, limits, &mut charge)?;
        // The bounded example has two authenticated calendar windows. Only
        // join registered tuples within each window on the exact raw region.
        let windows = [
            day_window(reader, &self.hours_time, 259200)?,
            day_window(reader, &self.hours_time, 345600)?,
        ];
        assert_eq!(windows[0]["subset"]["member_indices"], object!([0, 1, 2]));
        assert_eq!(windows[1]["subset"]["member_indices"], object!([3, 4]));
        assert_eq!(
            windows[0]["utc_intervals"],
            object!([
                {"start_utc":"259200","end_utc":"266400","offset_seconds":"0"},
                {"start_utc":"266400","end_utc":"342000","offset_seconds":"3600"}
            ])
        );
        let mut by_day_region = BTreeMap::new();
        for (target, member) in middle.space().members.iter().enumerate() {
            let day = utc_value(&member["date"], &mut charge)?;
            let region = member["region"]["value"].as_str().unwrap();
            assert_eq!(member["region"]["tag"], "text");
            by_day_region.insert((day, region), target);
        }
        let mut pairs = Vec::new();
        for (day, window) in [259200, 342000].into_iter().zip(&windows) {
            for index in window["subset"]["member_indices"].as_array().unwrap() {
                charge(1)?;
                let source = index.as_u64().unwrap() as usize;
                let region = &hours.space().members[source]["region"];
                assert_eq!(region["tag"], "text");
                if let Some(&target) = by_day_region.get(&(day, region["value"].as_str().unwrap()))
                {
                    pairs.push((source, target));
                }
            }
        }
        let time = MappingRelation::new(hours, middle, &pairs, limits)?;
        compose_with_meter(&time, &rename, hours, middle, days, limits, &mut charge)
    }

    fn read_plan(
        &self,
        reader: &Snapshot<'_>,
        workflow: &str,
        binding: &str,
        materialization: &str,
    ) -> Result<Vec<u8>, Error> {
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
            let consumer = tasks.iter().find(|task| task["path"] == "down").unwrap();
            let expected = object!({"kind":"output","task_path":"up","output_name":"other","mapping_relation_id":self.mapping});
            for name in ["x", "y"] {
                if consumer["bindings"][name] != expected {
                    return Err(Error("SPARSE_PORT_BINDING_MISMATCH"));
                }
            }
            let upstream = TaskPort::asset_output(
                &TaskOwner::new(definition_id, "up", p.limits)?,
                "other",
                p.limits,
            )?;
            let consumer = TaskOwner::new(definition_id, "down", p.limits)?;
            let x = TaskPort::input(&consumer, "x", p.limits)?;
            let y = TaskPort::input(&consumer, "y", p.limits)?;
            let asset_key = read_asset_key(reader, binding, &upstream)?;

            let assigned = &initial["command"]["arguments"]["task_partitions"];
            let load_bound = |value: &Value| {
                partition_domains::resolve(
                    c,
                    p,
                    &owner,
                    reader.cut,
                    &object!({"arguments":{"partition":value}}),
                )?
                .ok_or(Error("SPARSE_SELECTION_MISSING"))
            };
            // These are the retained task assignments, not caller-supplied
            // replacements chosen by current membership.
            assert_eq!(assigned["up"], self.assignments()["up"]);
            assert_eq!(assigned["down"], self.assignments()["down"]);
            let hour_bound = load_bound(&assigned["up"])?;
            let day_bound = load_bound(&assigned["down"])?;
            let load_space =
                |id| PinnedSpace::from_record(&reader.asset_record(id)?["record"], p.limits);
            let hours = load_space(&self.hours)?;
            let middle = load_space(&self.raw_days)?;
            let days = load_space(&self.days)?;
            let record = reader.asset_record(&self.mapping)?;
            let sequence: i64 = c
                .query_row(
                    "SELECT created_sequence FROM records WHERE record_id=?1",
                    [&self.mapping],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            let limits = flow_model::Limits {
                bytes: p.limits.bytes.min(8192),
                ..p.limits
            };
            let derived = self.derive(reader, &hours, &middle, &days, limits)?;
            if record["record"]["payload"] != serde_json::to_value(derived).unwrap() {
                return Err(Error("SPARSE_RELATION_DERIVATION_MISMATCH"));
            }

            let anchor =
                |index| PartitionSelection::for_member(&days, index, day_bound.time_axis());
            let populated = [
                anchor(3)?,
                PartitionSelection::parse(&assigned["down"], p.limits)?,
            ];
            let empty = [anchor(1)?];
            let select = |input, anchors| {
                ports::select_mapped(
                    MappedPortInput {
                        input,
                        upstream: &upstream,
                        relation_revision: &self.mapping,
                        anchors,
                    },
                    MappingDomains {
                        source_asset_key_id: &asset_key,
                        source: Domain {
                            space: &hours,
                            time: hour_bound.time_axis(),
                        },
                        target: Domain {
                            space: &days,
                            time: day_bound.time_axis(),
                        },
                    },
                    RegisteredRelation {
                        namespace: cut.namespace,
                        record: &record["record"],
                        registered_at: sequence.try_into().unwrap(),
                    },
                    cut,
                    limits,
                    &mut |n| read_operation::step(c, n),
                )
            };
            let x_slices = select(&x, &populated)?;
            let y_slices = select(&y, &empty)?;
            let inputs = [
                InputBinding {
                    input: &x,
                    upstream: &upstream,
                    selection: ports::Selection::Mapped(&x_slices),
                },
                InputBinding {
                    input: &y,
                    upstream: &upstream,
                    selection: ports::Selection::Mapped(&y_slices),
                },
            ];
            let invocation = InvocationId {
                run: initial["records"]["run"]["record_id"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
                revision: definition_id.to_owned(),
                task: "down".into(),
            };
            let batch = [InvocationPorts {
                invocation: &invocation,
                owner: &consumer,
                inputs: &inputs,
                outputs: &[],
            }];
            let plan = ports::plan(
                &batch,
                &BTreeSet::from([upstream.clone()]),
                cut,
                16,
                &mut |actual_cut, port, slice| {
                    assert_eq!(actual_cut, cut);
                    assert_eq!(port, &upstream);
                    let index = slice.partition().unwrap().member_index();
                    assert!([0, 2, 4].contains(&index), "unexpected historical lookup");
                    if index == 0 {
                        read_acceptance(reader, materialization, binding, port, slice, &hours)
                    } else {
                        Ok(None)
                    }
                },
            )?;
            Ok(ports::pins::SubmissionPins::prepare(&plan, p.limits)?
                .canonical_bytes()
                .to_vec())
        })();
        operation.finish(&reader.connection, result)
    }
}
