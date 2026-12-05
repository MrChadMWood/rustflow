//! Private offline selection trial. No selection bytes convey write authority.
use super::*;
use flow_core::partition::{ports::pins::SubmissionPins, predecessor::PredecessorRange};
use flow_model::partition::{membership::AxisDefinition, time::utc_value, window::LocalGrain};

#[cfg(target_os = "linux")]
#[path = "backfill_admission.rs"]
mod admission;
#[cfg(target_os = "linux")]
pub(crate) use admission::observe_backfill_runtime;

pub(crate) const BACKFILL_SOURCE: &str = r#"from flow_sdk import Output, task

@task(outputs={"other": Output(codec="json"), "result": Output(codec="json")})
def up(): return {"other": 20, "result": 20}

@task(outputs={"other": Output(codec="json"), "result": Output(codec="json")})
def unused(): return {"other": 1, "result": 1}

@task
def down(x, y): return x + y
"#;

const MEMBERS: [i64; 4] = [259200, 342000, 428400, 514800];
// A different weekly anchor and slice, never the uncertain 342000 attempt.
// Use one decimal width throughout so byte-canonical membership order agrees
// with civil-day order in this fixture.
#[cfg(target_os = "linux")]
const ACCEPTANCE_MEMBERS: [i64; 4] = [1465200, 1551600, 1638000, 1724400];
pub(super) const MAX_REQUESTED: usize = 4;
const INVENTORY_ROWS: usize = 24;

#[derive(Clone, Copy)]
pub(in crate::workspace::dependency_tests) enum Handoff {
    #[cfg(target_os = "linux")]
    Admission,
    #[cfg(target_os = "linux")]
    Uncertain,
    #[cfg(target_os = "linux")]
    SlicedAcceptance { protected: bool },
}

pub(super) struct Rules {
    membership: String,
    predecessor: String,
    members: [i64; 4],
    #[cfg(target_os = "linux")]
    handoff: Option<Handoff>,
}

fn day(utc: i64) -> Value {
    object!({"tag":"int","decimal":utc.to_string()})
}

fn coordinate(utc: i64) -> Value {
    object!({"day":day(utc)})
}

fn membership(previous: Option<&str>, active: &[i64], retired: &[i64]) -> Value {
    object!({"axis":"day","value_type":"INT","previous_revision_id":previous,
        "active_values":active.iter().copied().map(day).collect::<Vec<_>>(),
        "retired_values":retired.iter().copied().map(day).collect::<Vec<_>>()})
}

fn space(membership: &str, members: &[i64]) -> Value {
    object!({"axes":["day"],"members":members.iter().copied().map(coordinate).collect::<Vec<_>>(),
        "axis_definitions":{"day":{"kind":"DYNAMIC","membership_revision_id":membership}}})
}

fn time(space: &str, axis: &str) -> Value {
    object!({"space_revision_id":space,"axis":axis,"tzif_hex":fixture_tzif(),
        "start_utc":"-86400","end_utc":"2300000"})
}

pub(crate) fn register_backfill(
    store: &mut Store<'_>,
    owner: &OwnerStamp,
    handoff: Option<Handoff>,
) -> Weekly {
    #[cfg(target_os = "linux")]
    let members = if matches!(handoff, Some(Handoff::SlicedAcceptance { .. })) {
        ACCEPTANCE_MEMBERS
    } else {
        MEMBERS
    };
    #[cfg(not(target_os = "linux"))]
    let members = {
        assert!(handoff.is_none());
        MEMBERS
    };
    let mut add = |id, kind, payload| asset_record(store, owner, id, kind, payload);
    let membership = add(333, "partition_membership", membership(None, &members, &[]));
    let daily = add(334, "partition_space", space(&membership, &members));
    let weekly = add(
        335,
        "partition_space",
        object!({"axes":["week"],"members":[{"week":day(members[0])}]}),
    );
    let daily_time = add(336, "partition_time_axis", time(&daily, "day"));
    let weekly_time = add(337, "partition_time_axis", time(&weekly, "week"));
    let relation = |pairs| object!({"source_space_revision_id":daily,"target_space_revision_id":weekly,"pairs":pairs});
    let mapping = add(
        338,
        "partition_mapping",
        relation(object!([[0, 0], [1, 0], [2, 0], [3, 0]])),
    );
    let excluded = add(339, "partition_mapping", relation(object!([])));
    let predecessor = add(
        340,
        "partition_mapping",
        object!({"source_space_revision_id":daily,"target_space_revision_id":daily,
            "pairs":[[0,1],[1,2],[2,3]]}),
    );
    Weekly {
        backfill: Some(Rules {
            membership,
            predecessor,
            members,
            #[cfg(target_os = "linux")]
            handoff,
        }),
        daily,
        daily_time,
        weekly,
        weekly_time,
        mapping,
        excluded,
    }
}

pub(super) fn register_coverage(
    store: &mut Store<'_>,
    path: &Path,
    definition: &Value,
    environment: &Value,
    space: &str,
    rules: &Rules,
) -> String {
    let binding = register_producer(
        store,
        definition,
        environment,
        space,
        coordinate(rules.members[0]),
    );
    let snapshot = Snapshot::open(path, store.profile).unwrap();
    let mut payload = snapshot.asset_record(&binding).unwrap()["record"]["payload"].clone();
    drop(snapshot);
    for (id, utc) in [341, 342]
        .into_iter()
        .zip(rules.members[1..3].iter().copied())
    {
        payload["partition"]["values"] = coordinate(utc);
        asset_record(store, &store.stamp(), id, "asset_binding", payload.clone());
    }
    binding
}

#[derive(Clone, Copy)]
struct Request<'a> {
    workflow: &'a str,
    mapping: &'a str,
    registered_binding: &'a str,
    producer: &'a str,
    requested: &'a [PartitionSelection],
}

fn cut_pin(header: &Value) -> Value {
    object!({"namespace":header["workspace_id"],"incarnation":header["incarnation"],
        "owner_generation":header["generation"],"sequence":header["last_sequence"],
        "head_acceptance":header["head_acceptance"]})
}

/// One complete finite registry inventory in the exact producer scope. An
/// absent binding means unknown coverage, not proved missing. Multiple exact
/// bindings/acceptances are outside this trial (no implicit winner policy).
struct Inventory<'a> {
    records: &'a [Value],
    binding: &'a Value,
}

impl Inventory<'_> {
    fn binding_for(&self, slice: &AssetSlice, days: &PinnedSpace) -> Result<Option<&str>, Error> {
        let selected = slice.partition().ok_or(Error("BACKFILL_SLICE_MISMATCH"))?;
        let partition = object!({"space_revision_id":days.id(),"values":selected.member(days)?});
        if self.binding["asset_key_id"] != slice.asset_key_id() {
            return Err(Error("BACKFILL_SLICE_MISMATCH"));
        }
        unique(self.records.iter().filter_map(|item| {
            let record = &item["record"];
            let id = record["record_id"].as_str()?;
            let payload = &record["payload"];
            (id.starts_with("asset_binding:")
                && ["target", "scope", "asset_key_id", "asset_definition_id"]
                    .iter()
                    .all(|field| payload[field] == self.binding[field])
                && payload["partition"] == partition)
                .then_some(id)
        }))
    }

    fn acceptance_for(&self, binding: &str) -> Result<Option<&str>, Error> {
        unique(self.records.iter().filter_map(|item| {
            let record = &item["record"];
            let id = record["record_id"].as_str()?;
            (id.starts_with("materialization:") && record["payload"]["asset_binding_id"] == binding)
                .then_some(id)
        }))
    }
}

fn unique<'a>(mut values: impl Iterator<Item = &'a str>) -> Result<Option<&'a str>, Error> {
    let found = values.next();
    if values.next().is_some() {
        return Err(Error("BACKFILL_AMBIGUOUS_EVIDENCE"));
    }
    Ok(found)
}

impl Rules {
    fn prepare(
        &self,
        reader: &Snapshot<'_>,
        weekly: &Weekly,
        expected_cut: &Value,
        request: Request<'_>,
    ) -> Result<Vec<u8>, Error> {
        if request.requested.len() > MAX_REQUESTED {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let requested: BTreeSet<_> = request.requested.iter().collect();
        if requested.is_empty() || requested.len() != request.requested.len() {
            return Err(Error("BACKFILL_INVALID_REQUEST"));
        }
        let operation = reader.read_operation()?;
        let result = (|| {
            if cut_pin(&reader.summary_fields()?) != *expected_cut {
                return Err(Error("BACKFILL_CUT_MISMATCH"));
            }
            let scope = reader.asset_record(request.registered_binding)?;
            let scope = &scope["record"]["payload"];
            if scope["target"]["producer_binding_id"] != request.producer {
                return Err(Error("BACKFILL_PRODUCER_MISMATCH"));
            }
            let page = reader.asset_records(None, INVENTORY_ROWS)?;
            if page["has_more"] != false {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let inventory = Inventory {
                records: page["records"].as_array().ok_or(Error("CORRUPT_STORE"))?,
                binding: scope,
            };
            // Bounds are local civil seconds, not the UTC coordinates.
            let shift = if self.members == MEMBERS {
                0
            } else {
                2 * 604800
            };
            let range = PredecessorRange::new(LocalGrain::Day, 259200 + shift, 604800 + shift, 1)?;
            let order = reader.partition_predecessors(&weekly.daily_time, range)?;
            if order["relation"] != reader.asset_record(&self.predecessor)?["record"]["payload"] {
                return Err(Error("BACKFILL_PREDECESSOR_RULE_MISMATCH"));
            }
            with_week_plan(
                reader,
                request.workflow,
                request.mapping,
                None,
                request.registered_binding,
                |port, slice, days| {
                    let Some(binding) = inventory.binding_for(slice, days)? else {
                        return Ok(None);
                    };
                    let Some(id) = inventory.acceptance_for(binding)? else {
                        return Ok(None);
                    };
                    read_acceptance(reader, id, binding, port, slice, days)?
                        .map(Some)
                        .ok_or(Error("BACKFILL_EVIDENCE_MISMATCH"))
                },
                |plan, initial, cut, days| {
                    if days.id() != weekly.daily
                        || !matches!(
                            days.space().axis_definitions.get("day"),
                            Some(AxisDefinition::Dynamic { membership_revision_id })
                                if membership_revision_id == &self.membership
                        )
                    {
                        return Err(Error("BACKFILL_MEMBERSHIP_MISMATCH"));
                    }
                    let [inputs] = plan.inputs() else {
                        return Err(Error("BACKFILL_MAPPING_MISMATCH"));
                    };
                    let [input] = inputs.as_slice() else {
                        return Err(Error("BACKFILL_MAPPING_MISMATCH"));
                    };
                    let Requirements::Required(mapped) = &input.requirements else {
                        return Err(Error("BACKFILL_MAPPING_MISMATCH"));
                    };
                    let p = reader.profile;
                    let upstream = input.binding.upstream;
                    let assigned = PartitionSelection::parse(
                        &initial["command"]["arguments"]["task_partitions"]
                            [upstream.owner().task_path()],
                        p.limits,
                    )?;
                    let workspace_plan = &initial["records"]["plan"];
                    let unit = object!({"task_path":upstream.owner().task_path(),
                        "output_name":upstream.name(),"mapped_key":null,"partition_key":assigned.unit_key()});
                    let units = workspace_plan["payload"]["units"]
                        .as_array()
                        .ok_or(Error("CORRUPT_STORE"))?;
                    if !units
                        .iter()
                        .any(|entry| entry["unit"] == unit && entry["action"] == "EXECUTE")
                    {
                        return Err(Error("BACKFILL_PRODUCER_PLAN_MISMATCH"));
                    }
                    let mut rows = Vec::with_capacity(requested.len());
                    for (slice, evidence) in mapped {
                        let exact = slice.partition().ok_or(Error("BACKFILL_SLICE_MISMATCH"))?;
                        if !requested.contains(exact) {
                            continue;
                        }
                        let index = exact.member_index();
                        let binding = inventory.binding_for(slice, days)?;
                        let (coverage, accepted) = match (evidence, binding) {
                            (Evidence::Accepted(pin), Some(_)) => {
                                ("accepted_materialization", Some(pin))
                            }
                            (Evidence::Missing, Some(_)) => ("missing", None),
                            (Evidence::Missing, None) => ("unknown", None),
                            _ => return Err(Error("BACKFILL_EVIDENCE_MISMATCH")),
                        };
                        let relation = order["relation"]["pairs"]
                            .as_array()
                            .ok_or(Error("CORRUPT_STORE"))?;
                        let source = relation
                            .iter()
                            .find(|pair| pair[1].as_u64() == Some(index as u64));
                        let predecessor = if let Some(source) = source {
                            let previous = mapped
                                .iter()
                                .find(|(slice, _)| {
                                    slice.partition().is_some_and(|part| {
                                        Some(part.member_index() as u64) == source[0].as_u64()
                                    })
                                })
                                .ok_or(Error("BACKFILL_PREDECESSOR_OUTSIDE_MAPPING"))?;
                            let pin = match &previous.1 {
                                Evidence::Accepted(pin) => Some(pin),
                                Evidence::Missing => None,
                                Evidence::Planned { .. } => {
                                    return Err(Error("BACKFILL_EVIDENCE_MISMATCH"));
                                }
                            };
                            object!({"slice":previous.0,"materialization":pin,
                                "state":if pin.is_some() { "satisfied" } else { "not_proved" }})
                        } else if order["seed_requirements"]["member_indices"]
                            .as_array()
                            .is_some_and(|seeds| {
                                seeds.iter().any(|seed| seed.as_u64() == Some(index as u64))
                            })
                        {
                            // A boundary seed requirement is not seed authority.
                            object!({"state":"requires_explicit_seed"})
                        } else {
                            return Err(Error("BACKFILL_PREDECESSOR_RULE_MISMATCH"));
                        };
                        let decision = match coverage {
                            "accepted_materialization" => "already_covered",
                            "unknown" => "unknown",
                            _ if predecessor["state"] == "satisfied" => "eligible",
                            _ => "blocked_predecessor",
                        };
                        let utc = utc_value(&exact.member(days)?["day"], &mut |n| {
                            read_operation::step(&reader.connection, n)
                        })?;
                        rows.push((
                            utc,
                            object!({"slice":slice,"utc_start":utc.to_string(),
                            "coverage":coverage,"asset_binding":binding,"materialization":accepted,
                            "predecessor":predecessor,"decision":decision}),
                        ));
                    }
                    if rows.len() != requested.len() {
                        return Err(Error("BACKFILL_SLICE_OUTSIDE_MAPPING"));
                    }
                    rows.sort_unstable_by_key(|(utc, _)| *utc);
                    let limits = flow_model::Limits {
                        bytes: p.limits.bytes.min(16_384),
                        nodes: p.limits.nodes.min(1024),
                        ..p.limits
                    };
                    let pins = SubmissionPins::prepare(plan, limits)?;
                    let result = object!({
                        "format":"rustflow/private-backfill-selection/v1",
                        "cut":expected_cut,
                        "policy":{"reprocess":"missing_materialization","order":"utc_day_start",
                            "batch":"one_exact_slice","predecessor_condition":"materialization",
                            "admission":"not_evaluated"},
                        "membership":self.membership,"producer_binding":request.producer,
                        "producer_port":upstream,"workspace_plan":workspace_plan["record_id"],
                        "workflow":request.workflow,"coverage_inventory_anchor":request.registered_binding,
                        "mapping_inputs":json::parse(pins.canonical_bytes(), limits)?,
                        "predecessor_rule":{"relation":self.predecessor,
                            "start":order["start_local_seconds"],"end":order["end_local_seconds"],
                            "lag_grains":order["lag_grains"],"grain":order["grain"]},
                        "requested":rows.into_iter().map(|(_, row)| row).collect::<Vec<_>>(),
                        "campaign_execution":"not_started","campaign_checks":"not_evaluated",
                    });
                    let sequence = cut.sequence.to_string();
                    if expected_cut["sequence"].as_str() != Some(sequence.as_str())
                        || expected_cut["namespace"] != cut.namespace
                    {
                        return Err(Error("BACKFILL_CUT_MISMATCH"));
                    }
                    identity::canonical(&result, limits)
                },
            )
        })();
        operation.finish(&reader.connection, result)
    }

    /// Match independently configured input and trusted original history. The
    /// retained bytes are never decoded into an acceptance or permit.
    fn verify(
        &self,
        reader: &Snapshot<'_>,
        weekly: &Weekly,
        expected_cut: &Value,
        request: Request<'_>,
        retained: &[u8],
    ) -> Result<(), Error> {
        if retained.len() > reader.profile.limits.bytes.min(16_384) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if self.prepare(reader, weekly, expected_cut, request)? != retained {
            return Err(Error("BACKFILL_SELECTION_MISMATCH"));
        }
        Ok(())
    }

    pub(super) fn check(
        &self,
        weekly: &Weekly,
        store: &mut Store<'_>,
        path: &Path,
        [before, original]: [&Snapshot<'_>; 2],
        (workflow, binding, command, materialization): (&str, &str, &str, &str),
    ) {
        let profile = store.profile;
        let limits = profile.limits;
        let select = |space: &str, time: &str, member_index| {
            PartitionSelection::parse(
                &object!({"space_revision_id":space,"time_axis_binding_id":time,
                    "member_index":member_index}),
                limits,
            )
            .unwrap()
        };
        let daily = |i| select(&weekly.daily, &weekly.daily_time, i);
        let shuffled = [daily(3), daily(1), daily(0), daily(2)];
        let scope = original.asset_record(binding).unwrap();
        let producer = scope["record"]["payload"]["target"]["producer_binding_id"]
            .as_str()
            .unwrap();
        let request = Request {
            workflow,
            mapping: &weekly.mapping,
            registered_binding: binding,
            producer,
            requested: &shuffled,
        };
        let cut = cut_pin(&original.summary_fields().unwrap());
        let changes = store.connection.total_changes();
        let retained = self.prepare(original, weekly, &cut, request).unwrap();
        let report = json::parse(&retained, limits).unwrap();
        let rows = report["requested"].as_array().unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| row["decision"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "already_covered",
                "eligible",
                "blocked_predecessor",
                "unknown"
            ]
        );
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row["slice"]["partition"], object!(daily(i)));
            assert_eq!(row["utc_start"], self.members[i].to_string());
        }
        let pin = object!(MaterializationPin::new(command, materialization).unwrap());
        assert_eq!(rows[0]["materialization"], pin);
        assert_eq!(rows[0]["predecessor"]["state"], "requires_explicit_seed");
        assert_eq!(rows[1]["coverage"], "missing");
        assert_eq!(rows[1]["predecessor"]["materialization"], pin);
        assert_eq!(rows[1]["predecessor"]["slice"], rows[0]["slice"]);
        assert_eq!(rows[2]["predecessor"]["state"], "not_proved");
        assert_eq!(rows[2]["predecessor"]["slice"], rows[1]["slice"]);
        assert!(rows[3]["asset_binding"].is_null());
        assert!(rows[1..].iter().all(|row| row["materialization"].is_null()));
        assert_eq!(report["campaign_execution"], "not_started");
        assert_eq!(report["campaign_checks"], "not_evaluated");
        let one = self
            .prepare(
                original,
                weekly,
                &cut,
                Request {
                    requested: &[daily(1)],
                    ..request
                },
            )
            .unwrap();
        // Unrequested history can satisfy a predecessor without being credited
        // as requested work. Neither the anchor nor the other days get rows.
        assert_eq!(
            json::parse(&one, limits).unwrap()["requested"],
            object!([&rows[1]])
        );

        // At the preceding cut the exact task already succeeded. That is not
        // coverage and does not satisfy this materialization predecessor gate.
        assert!(before.task_completion(command).unwrap().is_some());
        let old_cut = cut_pin(&before.summary_fields().unwrap());
        let pending = self.prepare(before, weekly, &old_cut, request).unwrap();
        let pending = json::parse(&pending, limits).unwrap();
        assert_eq!(pending["requested"][0]["decision"], "blocked_predecessor");
        assert_eq!(pending["requested"][1]["decision"], "blocked_predecessor");
        assert!(pending["requested"][0]["materialization"].is_null());
        assert_eq!(store.connection.total_changes(), changes);
        assert_eq!(original.connection.total_changes(), 0);
        assert_eq!(before.connection.total_changes(), 0);

        let owner = store.stamp();
        let [seed, a, b, c] = self.members;
        let successor_days = [a, b, c, c + 86400];
        let successor = asset_record(
            store,
            &owner,
            343,
            "partition_membership",
            membership(Some(&self.membership), &successor_days, &[seed]),
        );
        let replacement = asset_record(
            store,
            &owner,
            344,
            "partition_space",
            space(&successor, &successor_days),
        );
        let replacement_time = asset_record(
            store,
            &owner,
            345,
            "partition_time_axis",
            time(&replacement, "day"),
        );
        let changes = store.connection.total_changes();
        assert_eq!(
            original.asset_record(&successor),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        let mut reopened = Snapshot::open(path, profile).unwrap();
        let now = cut_pin(&reopened.summary_fields().unwrap());
        assert_eq!(
            reopened.asset_record(&successor).unwrap()["record"]["payload"]["retired_values"],
            object!([day(seed)])
        );
        assert_eq!(
            reopened.asset_record(&replacement).unwrap()["record"]["payload"]["members"][3],
            coordinate(successor_days[3])
        );
        assert_eq!(
            self.verify(&reopened, weekly, &cut, request, &retained),
            Err(Error("BACKFILL_CUT_MISMATCH"))
        );
        assert_eq!(
            self.verify(&reopened, weekly, &now, request, &retained),
            Err(Error("BACKFILL_SELECTION_MISMATCH"))
        );
        // New read-only connection, fixture-only original sequence selection.
        // No claim that ordinary Snapshot::open resumes a durable campaign.
        reopened.cut = original.cut;
        self.verify(
            &reopened,
            weekly,
            &cut,
            Request {
                requested: &[daily(0), daily(1), daily(2), daily(3)],
                ..request
            },
            &retained,
        )
        .unwrap();
        for (substitute, refusal) in [
            (
                Request {
                    requested: &[daily(1)],
                    ..request
                },
                "BACKFILL_SELECTION_MISMATCH",
            ),
            (
                Request {
                    requested: &[daily(1), daily(1)],
                    ..request
                },
                "BACKFILL_INVALID_REQUEST",
            ),
            (
                Request {
                    requested: &[daily(0), daily(1), daily(2), daily(3), daily(4)],
                    ..request
                },
                "RESOURCE_LIMIT",
            ),
            (
                Request {
                    requested: &[select(&replacement, &replacement_time, 0)],
                    ..request
                },
                "BACKFILL_SLICE_OUTSIDE_MAPPING",
            ),
            (
                Request {
                    mapping: &weekly.excluded,
                    ..request
                },
                "WEEKLY_RELATION_MISMATCH",
            ),
            (
                Request {
                    producer: binding,
                    ..request
                },
                "BACKFILL_PRODUCER_MISMATCH",
            ),
        ] {
            assert_eq!(
                self.verify(&reopened, weekly, &cut, substitute, &retained),
                Err(Error(refusal))
            );
        }
        let mut changed = report.clone();
        changed["requested"][3]["materialization"] = pin.clone();
        changed["requested"][3]["decision"] = "already_covered".into();
        assert_eq!(
            self.verify(
                &reopened,
                weekly,
                &cut,
                request,
                &identity::canonical(&changed, limits).unwrap()
            ),
            Err(Error("BACKFILL_SELECTION_MISMATCH"))
        );
        assert_eq!(reopened.connection.total_changes(), 0);
        assert_eq!(store.connection.total_changes(), changes);
        #[cfg(target_os = "linux")]
        if let Some(handoff) = self.handoff {
            admission::check(
                admission::FixedSelection {
                    rules: self,
                    weekly,
                    workspace: path,
                    profile,
                    sequence: original.cut,
                    cut: &cut,
                    request,
                    retained: &retained,
                },
                [&daily(1), &daily(2)],
                &pin,
                handoff,
            );
            // Read the workspace's current history as well as the frozen
            // report. Neither the hold nor the isolated standalone receipt
            // changes workspace coverage.
            let newest = Snapshot::open(path, profile).unwrap();
            let fresh = self.prepare(&newest, weekly, &now, request).unwrap();
            assert_eq!(
                json::parse(&fresh, limits).unwrap()["requested"],
                report["requested"]
            );
            let mut historical = Snapshot::open(path, profile).unwrap();
            historical.cut = original.cut;
            self.verify(&historical, weekly, &cut, request, &retained)
                .unwrap();
            assert_eq!(historical.connection.total_changes(), 0);
            assert_eq!(reopened.connection.total_changes(), 0);
            assert_eq!(store.connection.total_changes(), changes);
        }
    }
}

#[test]
fn bounded_backfill_selection_reopens_only_the_original_sparse_daily_cut() {
    fixture(PartitionPlannerFixture::Backfill(None));
}

fn fixture(mode: PartitionPlannerFixture) {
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
        Some(mode),
    );
}
