//! Bounded S11 planner and S15 readback.
use super::{
    weekly_planner_tests::{fixture_tzif, read_asset_key, read_workflow, register_producer},
    *,
};
use flow_core::partition::{
    compose_with_meter,
    ports::{
        self, Domain, InputBinding, InvocationPorts, MappingDomains, RegisteredRelation,
        condition::{self, Activity, Coverage, Decision, SliceFacts},
        pins::RetainedMappedInputs,
    },
};
use flow_model::{
    asset::AssetPayload,
    native_task::InvocationId,
    partition::{
        MappingRelation, PartitionSelection, PinnedSpace, time::utc_value, window::TimeWindowQuery,
    },
    workflow::partitions::ports::{
        AssetSlice, MappedPortInput, MaterializationPin, PortCut, TaskOwner, TaskPort,
    },
};
use std::collections::{BTreeMap, BTreeSet};

#[cfg(target_os = "linux")]
#[path = "mapped_condition_sensor_installed.rs"]
mod installed_sensor;
#[path = "sparse_mapped_execution.rs"]
mod mapped_execution;
#[path = "sparse_mapped_plan_record.rs"]
pub(super) mod mapped_plan_record;
#[path = "mapped_condition_sensor_tests.rs"]
mod mapped_sensor;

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
    executable: bool,
    source: [(i64, &'static str); 5],
    hours: String,
    hours_time: String,
    raw_days: String,
    days: String,
    days_time: String,
    regions: String,
    rename: String,
    unselected_rename: Option<String>,
    pub(super) mapping: String,
    pub(super) excluded: String,
}

#[derive(Clone, Copy)]
enum FixtureSelection {
    Original,
    OtherRename,
    OtherAnchors,
}

/// Explicit finite rule inputs, not inferred from the resulting relation.
#[derive(Clone, serde::Serialize)]
struct SparsePolicy {
    intermediate_space: String,
    static_rename: String,
    window_time_axis: String,
    // (local anchor, UTC day label used in the raw tuple join), in rule order.
    windows: [(i64, i64); 2],
    x_anchors: Vec<PartitionSelection>,
    y_anchors: Vec<PartitionSelection>,
}

#[derive(Clone, Copy)]
enum SparseEvidence<'a> {
    Fixture {
        materialization: &'a str,
        expected_lookups: &'a [usize],
    },
    /// One exact registered materialization from the only upstream child in
    /// this workflow. A different assigned source member is outside this
    /// selection, not proof of absence across the asset or other workflows.
    SelectedChild(&'a str),
}

/// An exact cut on a connection whose transaction and read budget are owned by
/// the caller. Issuance uses its writer transaction, not a second reader.
struct MappingCut<'a> {
    c: &'a Connection,
    p: &'a OperationalProfile,
    cut: i64,
    owner: OwnerStamp,
    workspace: String,
}

impl<'a> MappingCut<'a> {
    fn new(context: ContextInspection<'a>) -> Result<Self, Error> {
        let summary = context.summary_fields()?;
        Ok(Self {
            c: context.connection,
            p: context.profile,
            cut: context.cut,
            owner: OwnerStamp {
                incarnation: record_text(&summary["incarnation"])?.into(),
                generation: record_text(&summary["generation"])?
                    .parse()
                    .map_err(|_| Error("CORRUPT_STORE"))?,
            },
            workspace: record_text(&summary["workspace_id"])?.into(),
        })
    }

    fn asset(&self, id: &str) -> Result<read_operation::ReadValue, Error> {
        let record = assets::registered_view(self.c, self.p, &self.owner, self.cut, id)?;
        assets::validate_registered_closure(self.c, self.p, &self.owner, self.cut, id)?;
        Ok(record)
    }

    fn completion(&self, command: &str) -> Result<read_operation::ReadValue, Error> {
        let completion = task_completions::read(self.c, self.p, command)?
            .ok_or(Error("MAPPED_RECORD_ACCEPTANCE_UNAVAILABLE"))?;
        if !(1..=self.cut).contains(&positive_sequence(&completion["committed_sequence"])?)
            || positive_sequence(&completion["owner_generation"])? > self.owner.generation
            || completion["incarnation"] != self.owner.incarnation
        {
            return Err(Error("MAPPED_RECORD_ACCEPTANCE_UNAVAILABLE"));
        }
        Ok(completion)
    }

    fn asset_key(&self, binding: &str, upstream: &TaskPort) -> Result<String, Error> {
        let binding = self.asset(binding)?;
        let target = &binding["payload"]["target"];
        if target["kind"] != "PRODUCED"
            || target["output"]["task_path"] != upstream.owner().task_path()
            || target["output"]["output_name"] != upstream.name()
            || self.asset(record_text(&target["producer_binding_id"])?)?["payload"]["definition_id"]
                != upstream.owner().definition_id()
        {
            return Err(Error("SPARSE_PORT_BINDING_MISMATCH"));
        }
        Ok(record_text(&binding["payload"]["asset_key_id"])?.into())
    }

    fn acceptance(
        &self,
        id: &str,
        binding: &str,
        upstream: &TaskPort,
        slice: &AssetSlice,
        hours: &PinnedSpace,
    ) -> Result<Option<MaterializationPin>, Error> {
        let record = match self.asset(id) {
            Ok(record) => record,
            Err(Error("ASSET_RECORD_NOT_FOUND" | "CONTEXT_NOT_AT_CUT")) => return Ok(None),
            Err(error) => return Err(error),
        };
        let payload = &record["payload"];
        let command = record_text(&payload["producer_command_id"])?;
        let completion = self.completion(command)?;
        let selected = slice.partition().ok_or(Error("SPARSE_SELECTION_MISSING"))?;
        if selected.time_axis_binding_id().is_none()
            || PartitionSelection::parse(
                &completion["command"]["arguments"]["partition"],
                self.p.limits,
            )? != *selected
            || completion["command"]["arguments"]["task_path"] != upstream.owner().task_path()
            || completion["outputs"][upstream.name()]["result"]["record_id"] != payload["result_id"]
            || payload["asset_key_id"] != slice.asset_key_id()
            || payload["asset_binding_id"] != binding
            || payload["definition_id"] != upstream.owner().definition_id()
            || payload["partition"]
                != object!({"space_revision_id":hours.id(),"values":selected.member(hours)?})
        {
            return Err(Error("MAPPED_RECORD_ACCEPTANCE_MISMATCH"));
        }
        Ok(Some(MaterializationPin::new(command, id)?))
    }
}

fn record_text(value: &Value) -> Result<&str, Error> {
    value.as_str().ok_or(Error("CORRUPT_STORE"))
}

fn positive_sequence(value: &Value) -> Result<i64, Error> {
    record_text(value)?
        .parse()
        .ok()
        .filter(|&sequence| sequence > 0 && exact_sequence(Some(value), sequence))
        .ok_or(Error("CORRUPT_STORE"))
}

#[test]
fn sparse_port_planner_reads_exact_date_region_pins_at_the_original_cut() {
    exercise_sparse(false);
}

#[test]
fn sparse_port_planner_prepares_exact_mapped_execution() {
    exercise_sparse(true);
}

pub(super) const NATIVE_SOURCE: &str =
    "@task\ndef up(): return None\n@task\ndef down(x, y, *, context: 'TaskContext'): return None\n";

pub(super) fn observe_interpreter() -> Value {
    let output = std::process::Command::new(std::env::var_os("RF_MAPPED_ORIGIN_PYTHON").unwrap())
        .env_clear()
        .args([
            "-I",
            "-S",
            "-c",
            include_str!("../../flow-cli/src/bin/local_preview/port_origin/mapped_loader.py"),
            "observe",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
#[ignore = "exports the private fixture using RF_MAPPED_ORIGIN_FIXTURE and RF_MAPPED_ORIGIN_PYTHON"]
fn sparse_port_planner_exports_native_origin_fixture() {
    exercise(PartitionPlannerFixture::MappedNativeOrigin);
    if let Some(path) = std::env::var_os("RF_MAPPED_OPERATOR_DATABASE") {
        use crate::native_task::{SqliteTaskStore, local_preview::NAMESPACE};
        SqliteTaskStore::initialize(std::path::Path::new(&path), NAMESPACE).unwrap();
    }
}

/// Whether this run hands the sparse fixture workspace to a shipped
/// `flow-local` binary, which opens it only under its embedded profile.
pub(super) fn hands_workspace_to_shipped_binary() -> bool {
    (cfg!(target_os = "linux")
        && std::env::var_os("RF_MAPPED_SENSOR_INSTALLED_FLOW_LOCAL").is_some())
        || std::env::var_os("RF_MAPPED_CONDITION_FLOW").is_some()
}

fn exercise_sparse(executable: bool) {
    exercise(PartitionPlannerFixture::SparseRegions { executable });
}

fn check_stock_condition(
    path: &std::path::Path,
    store: &mut Store<'_>,
    [active, completed, accepted, fresh]: [i64; 4],
    workflow: &str,
    asset_binding: &str,
    materialization: &str,
) {
    let profile = store.profile;
    let reader = Snapshot::open(path, profile).unwrap();
    let incarnation = reader.header["incarnation"].as_str().unwrap().to_owned();
    let workspace = reader.header["workspace_id"].as_str().unwrap().to_owned();
    let sibling_binding: String = reader
        .connection
        .query_row(
            "SELECT record_id FROM records WHERE domain='asset_binding' AND record_id<>?1",
            [asset_binding],
            |row| row.get(0),
        )
        .unwrap();
    drop(reader);
    let query = MappedConditionQuery {
        at: MappedHistoryCut {
            incarnation: &incarnation,
            cut: PortCut {
                namespace: &workspace,
                sequence: fresh.try_into().unwrap(),
            },
        },
        since: accepted.try_into().unwrap(),
        workflow,
        task: "down",
        input: "x",
        asset_binding,
        materialization: None,
    };
    let read = |query| {
        let reader = Snapshot::open(path, profile).unwrap();
        let result = reader.explain_mapped_condition(query);
        assert_eq!(reader.connection.total_changes(), 0);
        result
    };
    let at = |sequence: i64| MappedHistoryCut {
        cut: PortCut {
            sequence: sequence.try_into().unwrap(),
            ..query.at.cut
        },
        ..query.at
    };
    let active_report = read(MappedConditionQuery {
        at: at(active),
        since: active.try_into().unwrap(),
        ..query
    })
    .unwrap();
    assert_eq!(active_report["candidates"][0]["coverage"], "unknown");
    assert_eq!(
        active_report["candidates"][0]["decision"],
        "false_in_flight"
    );
    assert_eq!(active_report["any_in_flight"], true);
    let completed_report = read(MappedConditionQuery {
        at: at(completed),
        since: active.try_into().unwrap(),
        ..query
    })
    .unwrap();
    assert_eq!(completed_report["candidates"][0]["coverage"], "unknown");
    assert_eq!(completed_report["candidates"][0]["activity"], "idle");
    assert_eq!(
        completed_report["candidates"][0]["decision"],
        "unknown_coverage"
    );
    let accepted_query = MappedConditionQuery {
        at: at(accepted),
        since: completed.try_into().unwrap(),
        ..query
    };
    let accepted_report = read(accepted_query).unwrap();
    assert_eq!(
        accepted_report["candidates"][0]["coverage"],
        "newly_accepted"
    );
    assert_eq!(
        accepted_report["candidates"][0]["materialized_at"],
        accepted.to_string()
    );
    assert_eq!(accepted_report["candidates"][0]["decision"], "eligible");
    assert_eq!(accepted_report["any_updated"], true);
    // The unassigned east hour is in the registered relation; its binding
    // and any other child evidence do not cover this selected child.
    assert_eq!(accepted_report["candidates"].as_array().unwrap().len(), 2);
    assert_eq!(accepted_report["candidates"][1]["coverage"], "unknown");
    assert_eq!(accepted_report["candidates"][1]["activity"], "unknown");
    assert_eq!(accepted_report["execution_authorized"], false);
    let current_report = read(query).unwrap();
    assert_eq!(current_report["candidates"][0]["decision"], "false_current");
    assert_eq!(
        current_report["candidates"][0]["accepted"]["materialization_id"],
        materialization,
    );
    assert_eq!(
        read(MappedConditionQuery {
            materialization: Some(materialization),
            ..query
        })
        .unwrap(),
        current_report
    );
    assert!(current_report["any_updated"].is_null());
    assert_eq!(
        read(MappedConditionQuery {
            input: "y",
            ..query
        })
        .unwrap()["candidates"],
        current_report["candidates"]
    );
    assert!(
        read(MappedConditionQuery {
            task: "up",
            ..query
        })
        .is_err()
    );
    assert_eq!(
        read(MappedConditionQuery {
            asset_binding: &sibling_binding,
            ..query
        }),
        Err(Error("MAPPED_CONDITION_EVIDENCE_MISMATCH")),
    );
    for invalid in [
        MappedConditionQuery {
            at: at(completed),
            since: completed.try_into().unwrap(),
            materialization: Some(materialization),
            ..query
        },
        MappedConditionQuery {
            at: at(fresh + 1),
            ..query
        },
        MappedConditionQuery {
            at: MappedHistoryCut {
                incarnation: "other",
                ..query.at
            },
            ..query
        },
        MappedConditionQuery { since: 1, ..query },
        MappedConditionQuery {
            // The output-slot fact is inside the completion commit.
            since: (completed - 1).try_into().unwrap(),
            ..query
        },
        MappedConditionQuery {
            since: fresh as u64 + 1,
            ..query
        },
    ] {
        assert_eq!(
            read(invalid),
            Err(Error("MAPPED_CONDITION_CUT_UNAVAILABLE"))
        );
    }
    assert_eq!(read(accepted_query).unwrap(), accepted_report);
    let mut sensor = mapped_sensor::Journey::new(&workspace);
    let original_sensor = sensor.accept_update(
        path,
        || Snapshot::open(path, profile).unwrap(),
        accepted_query,
        [
            MappedConditionQuery {
                at: at(active),
                since: active as u64,
                ..query
            },
            MappedConditionQuery {
                at: at(completed),
                since: active as u64,
                ..query
            },
            query,
        ],
        &accepted_report,
    );
    #[cfg(target_os = "linux")]
    let installed = std::env::var_os("RF_MAPPED_SENSOR_INSTALLED_FLOW_LOCAL").map(|flow| {
        installed_sensor::Journey::run(
            flow,
            path,
            accepted_query,
            [
                (
                    MappedConditionQuery {
                        at: at(active),
                        since: active as u64,
                        ..query
                    },
                    "false_in_flight",
                ),
                (
                    MappedConditionQuery {
                        at: at(completed),
                        since: active as u64,
                        ..query
                    },
                    "unknown_coverage",
                ),
                (query, "false_current"),
            ],
            &accepted_report,
        )
    });
    if let Some(flow) = std::env::var_os("RF_MAPPED_CONDITION_FLOW") {
        use std::{io::Write, os::unix::fs::OpenOptionsExt};

        let profile = path.parent().unwrap().join("condition.json");
        let mut request = object!({
            "version":2, "workspace":path, "workspace_id":workspace, "incarnation":incarnation,
            "workflow_id":workflow, "task":"down", "input":"x", "asset_binding":asset_binding,
            "at":accepted.to_string(), "since":completed.to_string()
        });
        let invoke = |request: &Value| {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&profile)
                .unwrap();
            write!(file, "{request}").unwrap();
            drop(file);
            std::process::Command::new(&flow)
                .args(["mapped", "explain"])
                .arg(&profile)
                .output()
                .unwrap()
        };
        let output = invoke(&request);
        assert!(output.status.success(), "{output:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            accepted_report
        );
        request["activity"] = "idle".into();
        assert!(!invoke(&request).status.success());
    }

    // Start the fixture's follow-up writes with a fresh finite owner budget.
    // The subprocess probes can outlive the original budget while the fixture
    // still needs the same owner generation and original workspace cuts.
    store.owner_started = std::time::Instant::now();

    // Register a second original for the same child, plus a later valid
    // materialization of the same output and coordinate under another binding.
    let owner = store.stamp();
    let producer = current_report["producer_command_id"].as_str().unwrap();
    let second = store
        .record_asset_materialization(
            &owner,
            &event("command", 340),
            asset_binding,
            producer,
            &object!({"tag":"map","entries":{"revision":{"tag":"text","value":"second"}}}),
        )
        .unwrap();
    let second_id = second["record"]["record_id"].as_str().unwrap();
    let second_cut = Snapshot::open(path, profile).unwrap().cut;
    let reader = Snapshot::open(path, profile).unwrap();
    let mut crossed = reader.asset_record(asset_binding).unwrap()["record"]["payload"].clone();
    let mut crossed_producer = reader
        .asset_record(crossed["target"]["producer_binding_id"].as_str().unwrap())
        .unwrap()["record"]["payload"]
        .clone();
    drop(reader);
    crossed["scope"]["resource_scope"] = "crossed".into();
    crossed_producer["scope"] = crossed["scope"].clone();
    crossed["target"]["producer_binding_id"] =
        asset_record(store, &owner, 341, "producer_binding", crossed_producer).into();
    let crossed_binding = asset_record(store, &owner, 342, "asset_binding", crossed);
    let before_crossed = Snapshot::open(path, profile).unwrap().cut;
    let report = read(MappedConditionQuery {
        at: at(before_crossed),
        asset_binding: &crossed_binding,
        ..query
    })
    .unwrap();
    assert_eq!(report["candidates"][0]["decision"], "unknown_coverage");
    let crossed = store
        .record_asset_materialization(
            &owner,
            &event("command", 343),
            &crossed_binding,
            producer,
            &object!({"tag":"map","entries":{}}),
        )
        .unwrap();
    let crossed_id = crossed["record"]["record_id"].as_str().unwrap();
    // A fresh intent for the first record does not change its original birth.
    let replay = store
        .record_asset_materialization(
            &owner,
            &event("command", 344),
            asset_binding,
            producer,
            &object!({"tag":"map","entries":{}}),
        )
        .unwrap();
    assert_eq!(replay["record"]["record_id"], materialization);
    let latest_cut = Snapshot::open(path, profile).unwrap().cut;
    let latest_query = MappedConditionQuery {
        at: at(latest_cut),
        ..query
    };
    let latest_report = read(latest_query).unwrap();
    assert_eq!(latest_report["candidates"][0]["decision"], "eligible");
    assert_eq!(
        latest_report["candidates"][0]["accepted"]["materialization_id"],
        second_id
    );
    assert_eq!(
        latest_report["candidates"][0]["materialized_at"],
        second_cut.to_string()
    );
    for selector in [materialization, crossed_id] {
        assert_eq!(
            read(MappedConditionQuery {
                materialization: Some(selector),
                ..latest_query
            }),
            Err(Error("MAPPED_CONDITION_EVIDENCE_MISMATCH"))
        );
    }
    assert_eq!(read(query).unwrap(), current_report);
    assert_eq!(read(accepted_query).unwrap(), accepted_report);
    sensor.replay_after_advance(
        || Snapshot::open(path, profile).unwrap(),
        original_sensor,
        accepted_query,
        MappedConditionQuery {
            at: query.at,
            since: active as u64,
            ..accepted_query
        },
        MappedConditionQuery {
            at: latest_query.at,
            ..accepted_query
        },
    );
    #[cfg(target_os = "linux")]
    if let Some(installed) = installed {
        installed.replay(latest_query);
    }
    assert_eq!(
        read(MappedConditionQuery {
            since: second_cut as u64,
            ..latest_query
        })
        .unwrap()["candidates"][0]["decision"],
        "false_current"
    );
}

fn exercise(fixture: PartitionPlannerFixture) {
    let profile = if matches!(
        fixture,
        PartitionPlannerFixture::SparseRegions { executable: false }
    ) {
        include_bytes!("../../../profiles/candidates/prepared-python-linux-dx008.json").as_slice()
    } else {
        TASK_CANDIDATE_PROFILE
    };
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
        profile,
        None,
        Some(fixture),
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

pub(super) fn register(store: &mut Store<'_>, owner: &OwnerStamp, executable: bool) -> Sparse {
    let mut source = SOURCE;
    if executable {
        // An equally sparse domain, but the exact east input now needs only
        // the fixture's one accepted hour. The other hours remain real tuples.
        source[2].1 = "b-west";
    }
    let mut add = |n, kind, payload| asset_record(store, owner, n, kind, payload);
    let regions = add(
        320,
        "partition_membership",
        membership(None, &["a-east", "b-west"]),
    );
    let hours = add(321, "partition_space", space(&source, Some(&regions)));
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
    let pairs = if executable {
        [[0, 0], [1, 2], [2, 2], [4, 3]]
    } else {
        [[0, 0], [1, 2], [2, 0], [4, 3]]
    };
    let mapping = add(
        327,
        "partition_mapping",
        object!({"source_space_revision_id":hours,"target_space_revision_id":days,
            "pairs":pairs}),
    );
    let excluded = add(
        328,
        "partition_mapping",
        object!({"source_space_revision_id":hours,"target_space_revision_id":days,"pairs":[]}),
    );
    let unselected_rename = (!executable).then(|| {
        add(
            332,
            "partition_mapping",
            object!({"source_space_revision_id":raw_days,"target_space_revision_id":days,
                "pairs":[[0,0],[1,2],[3,3]]}),
        )
    });
    Sparse {
        executable,
        source,
        hours,
        hours_time,
        raw_days,
        days,
        days_time,
        regions,
        rename,
        unselected_rename,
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

    pub(super) fn register_binding(
        &self,
        store: &mut Store<'_>,
        path: &std::path::Path,
        definition: &Value,
        environment: &Value,
    ) -> String {
        let binding = register_producer(
            store,
            definition,
            environment,
            &self.hours,
            coordinate(self.source[0]),
        );
        let snapshot = Snapshot::open(path, store.profile).unwrap();
        let mut next = snapshot.asset_record(&binding).unwrap()["record"]["payload"].clone();
        next["partition"]["values"] = coordinate(self.source[2]);
        drop(snapshot);
        let owner = store.stamp();
        asset_record(store, &owner, 315, "asset_binding", next);
        binding
    }

    fn discover_north(&self, store: &mut Store<'_>) -> (String, String, String) {
        let owner = store.stamp();
        let successor = asset_record(
            store,
            &owner,
            329,
            "partition_membership",
            membership(Some(&self.regions), &["a-east", "b-west", "c-north"]),
        );
        let mut expanded = self.source.to_vec();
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
        (successor, new_space, new_time)
    }

    pub(super) fn check(
        &self,
        store: &mut Store<'_>,
        path: &std::path::Path,
        workflow: &str,
        completed: &Value,
        (binding, active_cut): (&str, i64),
        native_environment: Option<&Value>,
    ) {
        let owner = store.stamp();
        let profile = store.profile;
        let command = completed["command"]["command_id"].as_str().unwrap();
        let before_acceptance = Snapshot::open(path, profile).unwrap();
        let materialized = store
            .record_asset_materialization(
                &owner,
                &event("command", 314),
                binding,
                command,
                &object!({"tag":"map","entries":{}}),
            )
            .unwrap();
        let id = materialized["record"]["record_id"].as_str().unwrap();
        if self.executable {
            let original = Snapshot::open(path, profile).unwrap();
            mapped_execution::check(
                self,
                store,
                path,
                [before_acceptance, original],
                workflow,
                (binding, id),
                native_environment,
            );
            return;
        }
        let plan = |snapshot: &Snapshot<'_>| {
            self.with_plan(snapshot, workflow, binding, id, |plan, _, _| {
                Ok(ports::pins::SubmissionPins::prepare(plan, profile.limits)?
                    .canonical_bytes()
                    .to_vec())
            })
        };
        let before_cut = before_acceptance.cut;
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
        drop(before_acceptance);

        let original = Snapshot::open(path, profile).unwrap();
        let retained = plan(&original).unwrap();
        let original_cut = original.cut;
        let namespace = original.summary_fields().unwrap();
        let window = day_window(
            &Snapshot::open(path, profile).unwrap(),
            &self.hours_time,
            259200,
        )
        .unwrap();
        assert_eq!(
            window["utc_intervals"],
            object!([
                {"start_utc":"259200","end_utc":"266400","offset_seconds":"0"},
                {"start_utc":"266400","end_utc":"342000","offset_seconds":"3600"}
            ])
        );

        // Keep this actual reader open across discovery. The candidate would
        // populate y's previously empty day, but it cannot change this cut.
        let (successor, new_space, new_time) = self.discover_north(store);
        assert_eq!(
            original.asset_record(&successor),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        assert_eq!(
            day_window(&original, &new_time, 259200),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        assert_eq!(plan(&original).unwrap(), retained);
        drop(original);

        let readback = flow_model::json::parse(&retained, profile.limits).unwrap();
        assert_eq!(readback["cut"], original_cut.to_string());
        assert_eq!(readback["namespace"], namespace["workspace_id"]);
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
        let fresh = Snapshot::open(path, profile).unwrap();
        let fresh_cut = fresh.cut;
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
        let at_new_cut = flow_model::json::parse(&plan(&fresh).unwrap(), profile.limits).unwrap();
        assert_eq!(at_new_cut["cut"], fresh.cut.to_string());
        // Even a fresh evidence cut doesn't substitute new membership for
        // the explicitly retained workflow and mapping endpoints.
        assert_eq!(at_new_cut["invocations"], readback["invocations"]);
        drop(fresh);

        self.check_condition(
            path,
            profile,
            [active_cut, before_cut, original_cut, fresh_cut],
            workflow,
            binding,
            id,
        );
        let expected_cut = PortCut {
            namespace: namespace["workspace_id"].as_str().unwrap(),
            sequence: original_cut.try_into().unwrap(),
        };
        let fresh = Snapshot::open(path, profile).unwrap();
        assert_eq!(fresh.cut, fresh_cut);
        self.with_plan(&fresh, workflow, binding, id, |plan, _, fresh_cut| {
            assert_eq!(
                RetainedMappedInputs::verify(plan, expected_cut, &retained, profile.limits)
                    .unwrap_err(),
                Error("MAPPED_INPUT_REPLAY_CUT_MISMATCH")
            );
            assert_eq!(
                RetainedMappedInputs::verify(plan, fresh_cut, &retained, profile.limits)
                    .unwrap_err(),
                Error("PORT_PINS_MISMATCH")
            );
            Ok(())
        })
        .unwrap();
        drop(fresh);
        // Use a new read-only connection at the original historical sequence,
        // not a transaction held across discovery. Selecting this cut is
        // fixture-only; Snapshot::open itself always opens the current cut.
        let mut reopened = Snapshot::open(path, profile).unwrap();
        reopened.cut = expected_cut.sequence.try_into().unwrap();
        self.check_replayed_inputs(
            &reopened,
            workflow,
            (binding, command, id),
            expected_cut,
            &retained,
        );
        assert_eq!(reopened.connection.total_changes(), 0);

        // Separately exercise the native historical reader without changing its
        // current cut or handing it fixture rules, plan pins or evidence maps.
        let reader = Snapshot::open(path, profile).unwrap();
        assert!(reader.cut > reopened.cut);
        let plan = &readback["invocations"][0];
        let definition = plan["asset_inputs"][0]["port"]["owner"]["definition_id"]
            .as_str()
            .unwrap();
        let input = TaskPort::input(
            &TaskOwner::new(definition, "down", profile.limits).unwrap(),
            "x",
            profile.limits,
        )
        .unwrap();
        let anchor =
            PartitionSelection::parse(&self.assignments()["down"], profile.limits).unwrap();
        let at = MappedHistoryCut {
            cut: expected_cut,
            incarnation: namespace["incarnation"].as_str().unwrap(),
        };
        let query = MappedPairQuery {
            at,
            workflow,
            input: &input,
            relation: &self.mapping,
            anchor: &anchor,
            materialization: id,
        };
        let exact = reader.read_workflow_mapped_pair(query).unwrap();
        assert_eq!(exact.workspace, expected_cut.namespace);
        assert_eq!(exact.incarnation, at.incarnation);
        assert_eq!(exact.evidence_sequence, expected_cut.sequence);
        assert_eq!(exact.workflow, workflow);
        let operation = reader.read_operation().unwrap();
        let expected = read_workflow(&reader, &store.stamp(), workflow);
        let (initial, _) = operation.finish(&reader.connection, expected).unwrap();
        assert_eq!(
            exact.workspace_plan,
            initial["records"]["plan"]["record_id"]
        );
        assert_eq!(exact.consumer_command, initial["task_commands"]["down"]);
        assert_eq!(exact.input, input);
        assert_eq!(object!(exact.upstream), inputs[0]["upstream"]);
        assert_eq!(exact.relation, self.mapping);
        assert_eq!(exact.anchor, anchor);
        assert_eq!(object!(exact.slice), slices[0]["slice"]);
        assert_eq!(object!(exact.accepted), slices[0]["evidence"]["pin"]);
        assert_eq!(exact.asset_binding, binding);
        assert_eq!(exact.producer_attempt, completed["attempt_id"]);
        assert_eq!(
            exact.result,
            completed["outputs"]["other"]["result"]["record_id"]
        );
        let other_anchor =
            PartitionSelection::parse(&selection(&self.days, &self.days_time, 3), profile.limits)
                .unwrap();
        assert_eq!(
            reader.read_workflow_mapped_pair(MappedPairQuery {
                relation: &self.excluded,
                ..query
            }),
            Err(Error("MAPPED_HISTORY_RELATION_MISMATCH"))
        );
        assert_eq!(
            reader.read_workflow_mapped_pair(MappedPairQuery {
                anchor: &other_anchor,
                ..query
            }),
            Err(Error("MAPPED_HISTORY_ANCHOR_MISMATCH"))
        );
        for sequence in [before_cut as u64, reader.cut as u64, reader.cut as u64 + 1] {
            assert_eq!(
                reader.read_workflow_mapped_pair(MappedPairQuery {
                    at: MappedHistoryCut {
                        cut: PortCut { sequence, ..at.cut },
                        ..at
                    },
                    ..query
                }),
                Err(Error("MAPPED_HISTORY_CUT_UNAVAILABLE"))
            );
        }
        assert_eq!(
            reader.read_workflow_mapped_pair(MappedPairQuery {
                at: MappedHistoryCut {
                    incarnation: "different-incarnation",
                    ..at
                },
                ..query
            }),
            Err(Error("MAPPED_HISTORY_CUT_UNAVAILABLE"))
        );
        assert_eq!(reader.read_workflow_mapped_pair(query), Ok(exact));
        assert_eq!(reader.connection.total_changes(), 0);

        let reader = Snapshot::open(path, profile).unwrap();
        let y = TaskPort::input(input.owner(), "y", profile.limits).unwrap();
        // The Definition binds both names to this edge. The workspace's
        // assignment proves the east pair for either name, not the fixture's
        // empty north selection for y.
        assert_eq!(
            reader
                .read_workflow_mapped_pair(MappedPairQuery { input: &y, ..query })
                .unwrap()
                .accepted,
            MaterializationPin::new(command, id).unwrap()
        );
        let north =
            PartitionSelection::parse(&selection(&self.days, &self.days_time, 1), profile.limits)
                .unwrap();
        assert_eq!(
            reader.read_workflow_mapped_pair(MappedPairQuery {
                input: &y,
                anchor: &north,
                ..query
            }),
            Err(Error("MAPPED_HISTORY_ANCHOR_MISMATCH"))
        );
        assert_eq!(reader.connection.total_changes(), 0);

        // Reuse the very same immutable workspace records and original
        // acceptance cut for independently valid but uncommitted policies.
        // The pinned Plan/request cannot tell the reader which one was used.
        for variant in [
            FixtureSelection::OtherRename,
            FixtureSelection::OtherAnchors,
        ] {
            let mut alternate = Snapshot::open(path, profile).unwrap();
            alternate.cut = reopened.cut; // fixture-only historical plan replay
            self.with_plan_using(
                &alternate,
                workflow,
                binding,
                id,
                variant,
                |plan, authority, cut| {
                    assert_eq!(cut, expected_cut);
                    for field in ["command", "records", "construction", "task_commands"] {
                        assert_eq!(authority[field], initial[field]);
                    }
                    let pins = ports::pins::SubmissionPins::prepare(plan, profile.limits)?;
                    match variant {
                        FixtureSelection::OtherRename => {
                            // Both registered static operands lower to the same
                            // relation; the changed north pair is unreachable at
                            // this membership cut. Even exact pins cannot tell.
                            pins.verify_retained(&retained)?;
                        }
                        FixtureSelection::OtherAnchors => {
                            assert_eq!(
                                pins.verify_retained(&retained),
                                Err(Error("PORT_PINS_MISMATCH"))
                            );
                            let other =
                                flow_model::json::parse(pins.canonical_bytes(), profile.limits)?;
                            let other_ports = &other["invocations"][0]["asset_inputs"];
                            assert_eq!(
                                other_ports[0]["mapping"]["anchors"],
                                object!([anchor, other_anchor])
                            );
                            assert_eq!(other_ports[0]["selection"], inputs[0]["selection"]);
                            assert_eq!(other_ports[1]["mapping"]["anchors"], object!([anchor]));
                            assert_eq!(
                                other_ports[1]["selection"],
                                object!({
                                    "state":"required", "slices":[&slices[0], &slices[1]]
                                })
                            );
                        }
                        FixtureSelection::Original => unreachable!(),
                    }
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(alternate.connection.total_changes(), 0);
        }
        check_stock_condition(
            path,
            store,
            [active_cut, before_cut, original_cut, fresh_cut],
            workflow,
            binding,
            id,
        );
    }

    fn check_replayed_inputs(
        &self,
        reader: &Snapshot<'_>,
        workflow: &str,
        (binding, command, materialization): (&str, &str, &str),
        expected_cut: PortCut<'_>,
        retained: &[u8],
    ) {
        let limits = reader.profile.limits;
        self.with_plan(
            reader,
            workflow,
            binding,
            materialization,
            |plan, initial, _| {
                // Independently configured consumer: no port or invocation is
                // inferred from a position in the reconstructed plan.
                let definition = initial["construction"]["definition"]["record_id"]
                    .as_str()
                    .unwrap();
                let invocation = InvocationId {
                    run: initial["records"]["run"]["record_id"]
                        .as_str()
                        .unwrap()
                        .into(),
                    revision: definition.into(),
                    task: "down".into(),
                };
                let down = TaskOwner::new(definition, "down", limits)?;
                let up = TaskOwner::new(definition, "up", limits)?;
                let x_port = TaskPort::input(&down, "x", limits)?;
                let y_port = TaskPort::input(&down, "y", limits)?;
                let upstream = TaskPort::asset_output(&up, "other", limits)?;
                let anchor = |index| {
                    PartitionSelection::parse(
                        &selection(&self.days, &self.days_time, index),
                        limits,
                    )
                };
                let x = MappedPortInput {
                    input: &x_port,
                    upstream: &upstream,
                    relation_revision: &self.mapping,
                    anchors: &[anchor(3)?, anchor(0)?],
                };
                let y = MappedPortInput {
                    input: &y_port,
                    anchors: &[anchor(1)?],
                    ..x
                };
                let replay = RetainedMappedInputs::verify(plan, expected_cut, retained, limits)?;
                let ports::Requirements::Required(rows) = replay.input(&invocation, x)? else {
                    panic!("x has exact required upstream tuples");
                };
                let [
                    (first, accepted),
                    (second, missing_east),
                    (third, missing_west),
                ] = rows.as_slice()
                else {
                    panic!("only the three exact configured upstream tuples qualify");
                };
                assert_eq!(
                    [first, second, third].map(|slice| slice.partition().unwrap().member_index()),
                    [0, 2, 4]
                );
                assert_eq!(
                    *accepted,
                    ports::Evidence::Accepted(MaterializationPin::new(command, materialization)?)
                );
                assert_eq!(*missing_east, ports::Evidence::Missing);
                assert_eq!(*missing_west, ports::Evidence::Missing);
                assert_eq!(
                    replay.input(&invocation, y)?,
                    &ports::Requirements::NoDependencies
                );
                let ordinary = TaskPort::named_output(&up, "other", limits)?;
                for substituted in [
                    MappedPortInput {
                        input: &y_port,
                        ..x
                    },
                    MappedPortInput {
                        upstream: &ordinary,
                        ..x
                    },
                    MappedPortInput {
                        relation_revision: &self.excluded,
                        ..y
                    },
                    MappedPortInput {
                        anchors: &[anchor(0)?, anchor(3)?],
                        ..x
                    },
                ] {
                    assert_eq!(
                        replay.input(&invocation, substituted),
                        Err(Error("MAPPED_INPUT_REPLAY_BINDING_MISMATCH"))
                    );
                }
                let wrong_run = InvocationId {
                    run: "other-run".into(),
                    ..invocation
                };
                assert_eq!(
                    replay.input(&wrong_run, x),
                    Err(Error("MAPPED_INPUT_REPLAY_BINDING_MISMATCH"))
                );
                assert_eq!(
                    RetainedMappedInputs::verify(
                        plan,
                        expected_cut,
                        retained,
                        flow_model::Limits {
                            bytes: retained.len() - 1,
                            ..limits
                        }
                    )
                    .unwrap_err(),
                    Error("RESOURCE_LIMIT")
                );
                Ok(())
            },
        )
        .unwrap();
    }

    fn check_condition(
        &self,
        path: &std::path::Path,
        profile: &OperationalProfile,
        [active, before, accepted, fresh]: [i64; 4],
        workflow: &str,
        binding: &str,
        materialization: &str,
    ) {
        use Decision::*;
        let mut expected_slices = None;
        assert!(active < before && before < accepted && accepted < fresh);
        for (cut, lower, expected_first) in [
            (active, active, FalseInFlight),
            (before, active, Eligible),
            (accepted, before, Eligible),
            (fresh, accepted, FalseCurrent),
            // Re-read the original active cut after later writes.
            (active, active, FalseInFlight),
        ] {
            // Condition explanations are independent of the live discovery
            // guard. Replay the captured cut on a fresh fixture-only reader:
            // a new operation on an old reader still expires at its opened_at
            // plus the profile lifetime, including time spent on other cuts.
            let mut reader = Snapshot::open(path, profile).unwrap();
            assert_eq!(reader.cut, fresh);
            reader.cut = cut;
            // The registered bindings specify the coverage scope. Validate the
            // full finite inventory: a point miss on member 4, which has no
            // such binding, cannot prove absence within a covered scope.
            let inventory = reader.asset_records(None, 48).unwrap();
            assert_eq!(inventory["has_more"], false);
            let records = inventory["records"].as_array().unwrap();
            let base = reader.asset_record(binding).unwrap();
            let base = &base["record"]["payload"];
            let covered = records
                .iter()
                .filter_map(|item| {
                    let record = &item["record"];
                    let payload = &record["payload"];
                    (record["record_id"].as_str()?.starts_with("asset_binding:")
                        && payload["target"] == base["target"]
                        && payload["scope"] == base["scope"]
                        && payload["asset_key_id"] == base["asset_key_id"]
                        && payload["partition"]["space_revision_id"] == self.hours)
                        .then_some(&payload["partition"]["values"])
                })
                .collect::<Vec<_>>();
            assert_eq!(covered.len(), 2);
            let visible = records
                .iter()
                .filter_map(|item| item["record"]["record_id"].as_str())
                .filter(|id| id.starts_with("materialization:"))
                .collect::<Vec<_>>();
            assert_eq!(
                visible,
                if reader.cut >= accepted {
                    vec![materialization]
                } else {
                    vec![]
                }
            );
            self.with_plan(
                &reader,
                workflow,
                binding,
                materialization,
                |plan, initial, cut| {
                    let c = &reader.connection;
                    let command = initial["task_commands"]["up"].as_str().unwrap();
                    let admission = runtime_admissions::load(c, reader.profile, command)?.unwrap();
                    assert!(
                        admission["committed_sequence"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .unwrap()
                            <= reader.cut
                    );
                    assert_eq!(admission["command"]["arguments"]["task_path"], "up");
                    assert_eq!(
                        admission["command"]["arguments"]["partition"],
                        self.assignments()["up"]
                    );
                    let launch_id = admission["launch_intent_id"].as_str().unwrap();
                    let (launch, _) =
                        launch::read_body_at(c, reader.profile, launch_id, reader.cut)?;
                    let activity = if reader.task_completion(command)?.is_some() {
                        Activity::Idle
                    } else if launch["state"] == "PERMITTED" {
                        Activity::InFlight {
                            reference: launch_id,
                        }
                    } else {
                        Activity::Unknown
                    };
                    let since = PortCut {
                        sequence: lower.try_into().unwrap(),
                        ..cut
                    };
                    let report =
                        condition::explain(plan, since, |same_cut, port, slice, evidence| {
                            assert_eq!(cut, same_cut);
                            assert_eq!(port.name(), "other");
                            let partition = slice.partition().unwrap();
                            let index = partition.member_index();
                            let materialized_at = match evidence {
                                ports::Evidence::Accepted(pin) => {
                                    assert_eq!(visible, [pin.materialization_id()]);
                                    // The existing sparse acceptance reader verified the
                                    // exact pin. Its registry visibility, not the producer
                                    // task's earlier completion, determines the delta.
                                    let sequence: i64 = c
                                        .query_row(
                                            "SELECT created_sequence FROM records WHERE record_id=?1",
                                            [pin.materialization_id()],
                                            |row| row.get(0),
                                        )
                                        .map_err(db_error)?;
                                    Some(sequence.try_into().unwrap())
                                }
                                _ => None,
                            };
                            Ok(SliceFacts {
                                cut: same_cut,
                                absence_proven: covered.contains(&&coordinate(self.source[index]))
                                    && matches!(evidence, ports::Evidence::Missing),
                                materialized_at,
                                activity: match index {
                                    0 => activity,
                                    // The one retained invocation of this producer in
                                    // this run is assigned to 0, not 2. No global
                                    // inactivity inference is made from a single run.
                                    2 => Activity::Idle,
                                    4 => Activity::Unknown,
                                    _ => panic!("unexpected condition candidate"),
                                },
                            })
                        })?;
                    assert_eq!(report.expression(), condition::EXPRESSION);
                    assert_eq!(report.cut(), cut);
                    assert_eq!(report.since(), since);
                    assert_eq!(report.inputs()[0].candidates, [0, 1, 2]);
                    assert!(report.inputs()[1].candidates.is_empty());
                    assert_eq!(report.inputs()[0].relation_revision, self.mapping);
                    assert_eq!(
                        report
                            .candidates()
                            .iter()
                            .map(|row| row.decision)
                            .collect::<Vec<_>>(),
                        [expected_first, Eligible, UnknownCoverage]
                    );
                    let first = &report.candidates()[0];
                    match expected_first {
                        FalseInFlight => {
                            assert_eq!(first.coverage, Coverage::Missing);
                            assert_eq!(
                                first.activity,
                                Activity::InFlight {
                                    reference: launch_id
                                }
                            );
                        }
                        Eligible if reader.cut == accepted => {
                            assert!(matches!(first.coverage, Coverage::NewlyAccepted { pin, at }
                            if pin.materialization_id() == materialization
                                && since.sequence < at && at <= cut.sequence));
                        }
                        Eligible => assert_eq!(first.coverage, Coverage::Missing),
                        FalseCurrent => {
                            assert!(matches!(first.coverage, Coverage::Current { pin, at }
                                if pin.materialization_id() == materialization && at <= since.sequence))
                        }
                        other => panic!("unexpected condition {other:?}"),
                    }
                    assert_eq!(report.candidates()[1].coverage, Coverage::Missing);
                    assert_eq!(report.candidates()[2].coverage, Coverage::CoverageUnknown);
                    let indices = |row: &condition::Candidate<'_>| {
                        row.slice.partition().unwrap().member_index()
                    };
                    assert_eq!(
                        report.eligible().map(indices).collect::<Vec<_>>(),
                        if expected_first == Eligible {
                            vec![0, 2]
                        } else {
                            vec![2]
                        }
                    );
                    let slices = report
                        .candidates()
                        .iter()
                        .map(|row| row.slice.clone())
                        .collect::<Vec<_>>();
                    let pinned = expected_slices.get_or_insert_with(|| slices.clone());
                    assert_eq!(*pinned, slices);
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(reader.connection.total_changes(), 0);
        }
    }

    fn derive(
        reader: &MappingCut<'_>,
        hours: &PinnedSpace,
        middle: &PinnedSpace,
        days: &PinnedSpace,
        policy: &SparsePolicy,
        limits: flow_model::Limits,
    ) -> Result<MappingRelation, Error> {
        let mut charge = |n| read_operation::step(reader.c, n);
        let rename = reader.asset(&policy.static_rename)?;
        let AssetPayload::Mapping(rename) = flow_model::asset::parse_record(&rename, limits)?
        else {
            return Err(Error("INVALID_PARTITION_MAPPING"));
        };
        let rename = rename.resolve(middle, days, limits, &mut charge)?;
        // The bounded example has two authenticated calendar windows. Only
        // join registered tuples within each window on the exact raw region.
        let mut by_day_region = BTreeMap::new();
        for (target, member) in middle.space().members.iter().enumerate() {
            let day = utc_value(&member["date"], &mut charge)?;
            let region = record_text(&member["region"]["value"])?;
            if member["region"]["tag"] != "text"
                || by_day_region.insert((day, region), target).is_some()
            {
                return Err(Error("SPARSE_RELATION_DERIVATION_MISMATCH"));
            }
        }
        let axis = reader.asset(&policy.window_time_axis)?;
        let AssetPayload::TimeAxis(axis) = flow_model::asset::parse_record(&axis, limits)? else {
            return Err(Error("SPARSE_RELATION_DERIVATION_MISMATCH"));
        };
        let fields = axis.fields(limits, &mut charge)?;
        let (space, calendar) = partition_domains::time_axis::compile(
            reader.c,
            reader.p,
            &reader.owner,
            reader.cut,
            &fields,
        )?;
        if space.id() != hours.id() {
            return Err(Error("SPARSE_RELATION_DERIVATION_MISMATCH"));
        }
        let mut pairs = Vec::new();
        for (local, day) in policy.windows {
            let expected: &[usize] = match (local, day) {
                (259200, 259200) => &[0, 1, 2],
                (345600, 342000) => &[3, 4],
                _ => return Err(Error("SPARSE_UNSUPPORTED_WINDOW")),
            };
            let request = object!({"axis_binding_id":policy.window_time_axis,"grain":"DAY",
                "anchor_local_seconds":local.to_string(),"preceding_grains":"0"});
            let query = TimeWindowQuery::parse(&request, reader.p.limits, &mut charge)?;
            let intervals = calendar.resolve_local_window(query.window, limits, &mut charge)?;
            let subset = flow_core::partition::window::select(
                &space,
                fields.axis(),
                &intervals,
                limits,
                &mut charge,
            )?;
            if subset.member_indices() != expected {
                return Err(Error("SPARSE_RELATION_DERIVATION_MISMATCH"));
            }
            for &source in subset.member_indices() {
                charge(1)?;
                let region = &hours
                    .space()
                    .members
                    .get(source)
                    .ok_or(Error("CORRUPT_STORE"))?["region"];
                if region["tag"] != "text" {
                    return Err(Error("SPARSE_RELATION_DERIVATION_MISMATCH"));
                }
                if let Some(&target) = by_day_region.get(&(day, record_text(&region["value"])?)) {
                    pairs.push((source, target));
                }
            }
        }
        let time = MappingRelation::new(hours, middle, &pairs, limits)?;
        compose_with_meter(&time, &rename, hours, middle, days, limits, &mut charge)
    }

    fn policy(
        &self,
        variant: FixtureSelection,
        limits: flow_model::Limits,
    ) -> Result<SparsePolicy, Error> {
        let anchor = |index| {
            PartitionSelection::parse(&selection(&self.days, &self.days_time, index), limits)
        };
        let (x_anchors, y_anchors) = match variant {
            _ if self.executable => (vec![anchor(0)?], vec![anchor(1)?]),
            FixtureSelection::OtherAnchors => (vec![anchor(0)?, anchor(3)?], vec![anchor(0)?]),
            _ => (vec![anchor(3)?, anchor(0)?], vec![anchor(1)?]),
        };
        Ok(SparsePolicy {
            intermediate_space: self.raw_days.clone(),
            static_rename: match variant {
                FixtureSelection::OtherRename => self.unselected_rename.clone().unwrap(),
                _ => self.rename.clone(),
            },
            window_time_axis: self.hours_time.clone(),
            windows: [(259200, 259200), (345600, 342000)],
            x_anchors,
            y_anchors,
        })
    }

    fn with_plan<T>(
        &self,
        reader: &Snapshot<'_>,
        workflow: &str,
        binding: &str,
        materialization: &str,
        consume: impl FnOnce(
            &ports::PortPlan<'_>,
            &WorkflowInitialView,
            PortCut<'_>,
        ) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.with_plan_using(
            reader,
            workflow,
            binding,
            materialization,
            FixtureSelection::Original,
            consume,
        )
    }

    fn with_plan_using<T>(
        &self,
        reader: &Snapshot<'_>,
        workflow: &str,
        binding: &str,
        materialization: &str,
        variant: FixtureSelection,
        consume: impl FnOnce(
            &ports::PortPlan<'_>,
            &WorkflowInitialView,
            PortCut<'_>,
        ) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let operation = reader.read_operation()?;
        let result = (|| {
            let expected_lookups: &[usize] = match variant {
                _ if self.executable => &[0],
                FixtureSelection::OtherAnchors => &[0, 2, 4, 0, 2],
                _ => &[0, 2, 4],
            };
            Self::with_policy_plan(
                &MappingCut::new(reader.context_inspection())?,
                workflow,
                binding,
                &self.policy(variant, reader.profile.limits)?,
                SparseEvidence::Fixture {
                    materialization,
                    expected_lookups,
                },
                consume,
            )
        })();
        operation.finish(&reader.connection, result)
    }

    fn with_policy_plan<T>(
        reader: &MappingCut<'_>,
        workflow: &str,
        binding: &str,
        policy: &SparsePolicy,
        evidence: SparseEvidence<'_>,
        consume: impl FnOnce(
            &ports::PortPlan<'_>,
            &WorkflowInitialView,
            PortCut<'_>,
        ) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let p = reader.p;
        let c = reader.c;
        let cut = PortCut {
            namespace: &reader.workspace,
            sequence: reader.cut.try_into().map_err(|_| Error("CORRUPT_STORE"))?,
        };
        valid_intent(workflow)?;
        let initial =
            workflows::initial(c, p, workflow)?.ok_or(Error("PLANNER_WORKFLOW_MISSING"))?;
        if initial["command"]["workspace"] != reader.workspace
            || initial["incarnation"] != reader.owner.incarnation
            || positive_sequence(&initial["committed_sequence"])? > reader.cut
            || positive_sequence(&initial["owner_generation"])? > reader.owner.generation
        {
            return Err(Error("CONTEXT_NOT_AT_CUT"));
        }
        let definition = &initial["construction"]["definition"];
        let definition_id = record_text(&definition["record_id"])?;
        let consumer = flow_model::task_context::select_task(definition, "down", p.limits)?;
        let relation = record_text(&consumer["bindings"]["x"]["mapping_relation_id"])?;
        let expected = object!({"kind":"output","task_path":"up","output_name":"other","mapping_relation_id":relation});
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
        let asset_key = reader.asset_key(binding, &upstream)?;

        let assigned = &initial["command"]["arguments"]["task_partitions"];
        let load_bound = |value: &Value| {
            partition_domains::resolve(
                c,
                p,
                &reader.owner,
                reader.cut,
                &object!({"arguments":{"partition":value}}),
            )?
            .ok_or(Error("SPARSE_SELECTION_MISSING"))
        };
        // These are the retained task assignments, not caller-supplied
        // replacements chosen by current membership.
        let hour_bound = load_bound(&assigned["up"])?;
        let day_bound = load_bound(&assigned["down"])?;
        let load_space = |id| PinnedSpace::from_record(&*reader.asset(id)?, p.limits);
        let source_assignment = PartitionSelection::parse(&assigned["up"], p.limits)?;
        let target_assignment = PartitionSelection::parse(&assigned["down"], p.limits)?;
        let hours = load_space(source_assignment.space_revision_id())?;
        let middle = load_space(&policy.intermediate_space)?;
        let days = load_space(target_assignment.space_revision_id())?;
        let record = reader.asset(relation)?;
        let sequence: i64 = c
            .query_row(
                "SELECT created_sequence FROM records WHERE record_id=?1",
                [relation],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        let limits = flow_model::Limits {
            bytes: p.limits.bytes.min(8192),
            ..p.limits
        };
        if hour_bound.time_axis().map(|pin| pin.binding_id())
            != Some(policy.window_time_axis.as_str())
        {
            return Err(Error("SPARSE_RELATION_DERIVATION_MISMATCH"));
        }
        let derived = Self::derive(reader, &hours, &middle, &days, policy, limits)?;
        if record["payload"] != object!(derived) {
            return Err(Error("SPARSE_RELATION_DERIVATION_MISMATCH"));
        }

        let select = |input, anchors| {
            ports::select_mapped(
                MappedPortInput {
                    input,
                    upstream: &upstream,
                    relation_revision: relation,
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
                    record: &record,
                    registered_at: sequence.try_into().map_err(|_| Error("CORRUPT_STORE"))?,
                },
                cut,
                limits,
                &mut |n| read_operation::step(c, n),
            )
        };
        let x_slices = select(&x, &policy.x_anchors)?;
        let y_slices = select(&y, &policy.y_anchors)?;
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
            run: record_text(&initial["records"]["run"]["record_id"])?.into(),
            revision: definition_id.to_owned(),
            task: "down".into(),
        };
        let batch = [InvocationPorts {
            invocation: &invocation,
            owner: &consumer,
            inputs: &inputs,
            outputs: &[],
        }];
        let selected_child = if let SparseEvidence::SelectedChild(id) = evidence {
            let slice = AssetSlice::new(&asset_key, Some(source_assignment))?;
            let pin = reader
                .acceptance(id, binding, &upstream, &slice, &hours)?
                .ok_or(Error("MAPPED_RECORD_ACCEPTANCE_UNAVAILABLE"))?;
            if initial["task_commands"]["up"] != pin.commit() {
                return Err(Error("MAPPED_RECORD_ACCEPTANCE_MISMATCH"));
            }
            Some((slice, pin))
        } else {
            None
        };
        let mut lookups = Vec::new();
        let plan = ports::plan(
            &batch,
            &BTreeSet::from([upstream.clone()]),
            cut,
            16,
            &mut |actual_cut, port, slice| {
                if actual_cut != cut || port != &upstream {
                    return Err(Error("MAPPED_RECORD_ACCEPTANCE_MISMATCH"));
                }
                let index = slice
                    .partition()
                    .ok_or(Error("SPARSE_SELECTION_MISSING"))?
                    .member_index();
                match evidence {
                    SparseEvidence::Fixture {
                        materialization, ..
                    } => {
                        assert!([0, 2, 4].contains(&index), "unexpected historical lookup");
                        lookups.push(index);
                        if index == 0 {
                            reader.acceptance(materialization, binding, port, slice, &hours)
                        } else {
                            Ok(None)
                        }
                    }
                    SparseEvidence::SelectedChild(_) => Ok(selected_child
                        .as_ref()
                        .filter(|(assigned, _)| assigned == slice)
                        .map(|(_, pin)| pin.clone())),
                }
            },
        )?;
        if let SparseEvidence::Fixture {
            expected_lookups, ..
        } = evidence
        {
            assert_eq!(lookups, expected_lookups);
        }
        consume(&plan, &initial, cut)
    }
}
