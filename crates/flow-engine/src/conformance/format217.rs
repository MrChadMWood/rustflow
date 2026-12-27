//! Partitions' and ordering's rows (format 217) on every backend: raw rows
//! round trip through the row interface, keys are unique and the schema
//! checks its rows, compare-and-set updates refuse a stale expectation,
//! the gate reads one stream's and one slice's standing, run retention
//! keeps a slice's current record and a pending consumer and removes the
//! run tables with their run, and restore checks the references. No engine
//! command writes these rows yet; the cases drive the store directly.

use super::automation::{automation, read, refused, write};
use super::retention::{apply_policy, finish, kept, retain_all, rule};
use super::*;
use crate::retention::Reason;
use flow_store_api::orders::*;
use flow_store_api::partitions::*;
use serde_json::json;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "partition_rows_round_trip_through_the_row_interface",
            partition_round_trip,
        ),
        (
            "partition_keys_are_unique_and_the_schema_checks_its_rows",
            partition_checks,
        ),
        (
            "slice_records_come_newest_per_slice_and_in_slice_order",
            slice_records,
        ),
        (
            "order_rows_round_trip_and_updates_compare_and_set",
            order_round_trip,
        ),
        (
            "the_gate_reads_a_units_standing_and_a_slices_newest_record",
            gate_standing,
        ),
        (
            "run_retention_keeps_current_records_and_pending_consumers",
            retention_guards,
        ),
        (
            "restore_checks_the_partition_and_order_references",
            restore_checks,
        ),
    ]
}

fn part(mutation: PartitionMutation) -> Mutation {
    Mutation::Partitions(mutation)
}

fn order(mutation: OrderMutation) -> Mutation {
    Mutation::Orders(mutation)
}

fn domain(name: &str, kind: DomainKind, revision: i64) -> PartitionDomainRow {
    PartitionDomainRow {
        name: name.into(),
        kind,
        state: DomainState::Active,
        revision,
        digest: blob_digest(name.as_bytes()),
        document: "{}".into(),
        managed_by: "project:sales".into(),
        changed_generation: 1,
        changed_at_ms: 1,
    }
}

fn definition(domain: &str, revision: i64) -> DomainRevisionRow {
    DomainRevisionRow {
        domain: domain.into(),
        revision,
        digest: blob_digest(format!("{domain}/{revision}").as_bytes()),
        document: "{}".into(),
        created_at_ms: revision,
    }
}

fn member(domain: &str, key: &str, revision: i64, ordinal: i64) -> PartitionMemberRow {
    PartitionMemberRow {
        domain: domain.into(),
        key: key.into(),
        added_revision: revision,
        ordinal,
        added_at_ms: 10,
        source: "declared".into(),
        retired_revision: None,
        retired_at_ms: None,
        retired_reason: None,
    }
}

fn binding(asset: &str, domain: &str) -> AssetPartitionRow {
    AssetPartitionRow {
        asset: asset.into(),
        domain: domain.into(),
        digest: blob_digest(asset.as_bytes()),
        document: "{}".into(),
        managed_by: "project:sales".into(),
        changed_generation: 1,
    }
}

fn selection(run: &str, domain: &str, revision: i64) -> RunPartitionRow {
    RunPartitionRow {
        run: run.into(),
        domain: domain.into(),
        revision,
        selection: "{\"keys\":[\"eu\"]}".into(),
        count: 1,
    }
}

fn bound(run: &str, task: &str, key: &str, source: &str) -> AssetInputRow {
    AssetInputRow {
        run: run.into(),
        task: task.into(),
        parameter: "orders".into(),
        partition_key: key.into(),
        asset: "orders".into(),
        state: AssetInputState::Bound,
        commit: Some(format!("{source}-a")),
        slot: Some("return".into()),
        source_run: Some(source.into()),
        epoch: 1,
        resolved_at_ms: 10,
    }
}

fn record(run: &str, partition: Option<&str>, at_ms: i64, order_key: i64) -> MaterializationRow {
    MaterializationRow {
        commit: format!("{run}-a"),
        asset: "orders".into(),
        partition: partition.map(Into::into),
        run: run.into(),
        task: "a".into(),
        epoch: 1,
        attempt: format!("{run}-attempt"),
        slot: "return".into(),
        size: 3,
        digest: blob_digest(run.as_bytes()),
        accepted_at_ms: at_ms,
        coverage: Coverage::Value,
        order_key,
    }
}

fn stream(name: &str) -> OrderStreamRow {
    OrderStreamRow {
        stream: name.into(),
        start: Some("2026-01-01".into()),
        revision: 0,
        created_at_ms: 1,
        changed_at_ms: 1,
    }
}

fn unit(stream: &str, position: &str) -> OrderUnitRow {
    OrderUnitRow {
        stream: stream.into(),
        position: position.into(),
        label: position.into(),
        revision: 0,
        facts: Vec::new(),
        grouped: false,
        commit: None,
        run: None,
        task: None,
        accepted_at_ms: None,
        changed_at_ms: 1,
    }
}

/// `unit` after the accepted success `commit` of `run`'s task `a`.
fn accepted(stream: &str, position: &str, run: &str, revision: i64) -> OrderUnitRow {
    OrderUnitRow {
        revision,
        facts: vec![OrderFact::Materialized, OrderFact::Succeeded],
        commit: Some(format!("{run}-a")),
        run: Some(run.into()),
        task: Some("a".into()),
        accepted_at_ms: Some(20),
        changed_at_ms: 20,
        ..unit(stream, position)
    }
}

fn occupant(run: &str, task: &str, stream: &str, position: &str) -> OrderMemberRow {
    OrderMemberRow {
        run: run.into(),
        task: task.into(),
        stream: stream.into(),
        position: position.into(),
    }
}

fn decision(run: &str, task: &str, kind: OrderDecisionKind) -> OrderDecisionRow {
    OrderDecisionRow {
        run: run.into(),
        task: task.into(),
        epoch: 1,
        kind,
        gates: "[]".into(),
        cut_ms: 5,
        decided_at_ms: 6,
    }
}

fn batch(name: &str, first: i64, last: i64) -> EvaluationBatchRow {
    EvaluationBatchRow {
        batch: name.into(),
        automation: "watch".into(),
        first_evaluation: first,
        last_evaluation: last,
        incarnation: "i1".into(),
        reserved_at_ms: 1,
        manifest_sha256: None,
        manifest_size: None,
    }
}

fn partition_round_trip<B: Backend>(h: &mut Harness<B>) {
    let _ = h.engine();
    let mut store = h.connect();
    let mut sensor = automation("watch", AutomationKind::Sensor);
    sensor.evaluation = 3;
    let regions = domain("regions", DomainKind::Static, 1);
    let mut retired = member("regions", "us", 1, 1);
    write(
        &mut store,
        vec![
            Mutation::InsertAutomation(sensor),
            part(PartitionMutation::PutDomain {
                expect_revision: None,
                row: regions.clone(),
            }),
            part(PartitionMutation::InsertDomainRevision(definition(
                "regions", 1,
            ))),
            part(PartitionMutation::InsertMember(member(
                "regions", "eu", 1, 0,
            ))),
            part(PartitionMutation::InsertMember(retired.clone())),
            part(PartitionMutation::PutAssetPartition {
                expect_generation: None,
                row: binding("orders", "regions"),
            }),
            part(PartitionMutation::InsertRunPartition(selection(
                "r", "regions", 1,
            ))),
            part(PartitionMutation::InsertAssetInput(bound(
                "r", "a", "eu", "src",
            ))),
            part(PartitionMutation::InsertAssetInput(AssetInputRow {
                state: AssetInputState::Missing,
                commit: None,
                slot: None,
                source_run: None,
                ..bound("r", "a", "us", "src")
            })),
            part(PartitionMutation::InsertEvaluationBatch(batch("b1", 0, 2))),
        ],
    )
    .unwrap();
    // A definition change raises the revision; retiring a member at it.
    let mut changed = regions.clone();
    changed.revision = 2;
    changed.changed_generation = 2;
    retired.retired_revision = Some(2);
    retired.retired_at_ms = Some(30);
    write(
        &mut store,
        vec![
            part(PartitionMutation::PutDomain {
                expect_revision: Some(1),
                row: changed.clone(),
            }),
            part(PartitionMutation::InsertDomainRevision(definition(
                "regions", 2,
            ))),
            part(PartitionMutation::RetireMember {
                domain: "regions".into(),
                key: "us".into(),
                added_revision: 1,
                retired_revision: 2,
                retired_at_ms: 30,
                reason: None,
            }),
            part(PartitionMutation::AcknowledgeEvaluationBatch {
                batch: "b1".into(),
                manifest_sha256: blob_digest(b"manifest"),
                manifest_size: 9,
            }),
            part(PartitionMutation::SetExportedEvaluation {
                automation: "watch".into(),
                expect: 0,
                exported: 2,
            }),
        ],
    )
    .unwrap();
    read(&mut store, |tx| {
        assert_eq!(tx.load_partition_domain("regions")?, Some(changed.clone()));
        assert_eq!(tx.load_partition_domains(None, 10)?, vec![changed.clone()]);
        assert_eq!(
            tx.load_partition_domain_revision("regions", 1)?,
            Some(definition("regions", 1))
        );
        assert_eq!(
            tx.load_partition_domain_revision("regions", 5)?,
            Some(definition("regions", 2))
        );
        // At revision 1 both keys were members; at 2 only `eu`.
        let keys = |rows: Vec<PartitionMemberRow>| -> Vec<String> {
            rows.into_iter().map(|row| row.key).collect()
        };
        assert_eq!(
            keys(tx.load_partition_members("regions", 1, None, 10)?),
            ["eu", "us"]
        );
        assert_eq!(
            keys(tx.load_partition_members("regions", 2, None, 10)?),
            ["eu"]
        );
        assert_eq!(
            keys(tx.load_partition_members("regions", 1, Some(0), 10)?),
            ["us"]
        );
        assert_eq!(
            tx.load_partition_member("regions", "us")?,
            Some(retired.clone())
        );
        assert_eq!(tx.load_partition_member_revision("regions")?, Some(2));
        assert_eq!(
            tx.load_asset_partition("orders")?,
            Some(binding("orders", "regions"))
        );
        assert_eq!(
            tx.load_asset_partitions(None, 10)?,
            vec![binding("orders", "regions")]
        );
        assert_eq!(
            tx.load_run_partitions("r")?,
            vec![selection("r", "regions", 1)]
        );
        let inputs = tx.load_asset_inputs("r", Some("a"))?;
        assert_eq!(inputs.len(), 2);
        assert_eq!(inputs[0], bound("r", "a", "eu", "src"));
        assert_eq!(inputs[1].state, AssetInputState::Missing);
        assert!(tx.load_asset_inputs("r", Some("b"))?.is_empty());
        assert_eq!(
            tx.load_evaluation_export("watch")?,
            Some(EvaluationExport {
                evaluation: 3,
                exported_evaluation: 2,
            })
        );
        let acknowledged = tx.load_evaluation_batch("b1")?.unwrap();
        assert_eq!(acknowledged.manifest_size, Some(9));
        assert!(tx.load_open_evaluation_batches(10)?.is_empty());
        Ok(())
    });
}

fn partition_checks<B: Backend>(h: &mut Harness<B>) {
    let _ = h.engine();
    let mut store = h.connect();
    let mut sensor = automation("watch", AutomationKind::Sensor);
    sensor.evaluation = 2;
    write(
        &mut store,
        vec![
            Mutation::InsertAutomation(sensor),
            part(PartitionMutation::PutDomain {
                expect_revision: None,
                row: domain("regions", DomainKind::Static, 1),
            }),
            part(PartitionMutation::InsertMember(member(
                "regions", "eu", 1, 0,
            ))),
            part(PartitionMutation::PutAssetPartition {
                expect_generation: None,
                row: binding("orders", "regions"),
            }),
            part(PartitionMutation::InsertEvaluationBatch(batch("b1", 0, 1))),
        ],
    )
    .unwrap();
    refused(
        &mut store,
        part(PartitionMutation::PutDomain {
            expect_revision: None,
            row: domain("regions", DomainKind::Static, 1),
        }),
        "a second domain of one name",
    );
    refused(
        &mut store,
        part(PartitionMutation::PutDomain {
            expect_revision: Some(7),
            row: domain("regions", DomainKind::Static, 8),
        }),
        "a domain update at a stale revision",
    );
    refused(
        &mut store,
        part(PartitionMutation::PutDomain {
            expect_revision: Some(1),
            row: domain("regions", DomainKind::Time, 2),
        }),
        "a change of a domain's kind",
    );
    refused(
        &mut store,
        part(PartitionMutation::PutDomain {
            expect_revision: None,
            row: domain("zero", DomainKind::Static, 0),
        }),
        "a domain at revision 0",
    );
    // A key has at most one live membership.
    refused(
        &mut store,
        part(PartitionMutation::InsertMember(member(
            "regions", "eu", 2, 1,
        ))),
        "a second live membership of a key",
    );
    refused(
        &mut store,
        part(PartitionMutation::RetireMember {
            domain: "regions".into(),
            key: "eu".into(),
            added_revision: 1,
            retired_revision: 1,
            retired_at_ms: 5,
            reason: None,
        }),
        "a retirement not after its addition",
    );
    refused(
        &mut store,
        part(PartitionMutation::InsertMember(PartitionMemberRow {
            retired_reason: Some("never retired".into()),
            ..member("regions", "apac", 1, 7)
        })),
        "a retirement reason on a live member",
    );
    refused(
        &mut store,
        part(PartitionMutation::PutAssetPartition {
            expect_generation: Some(1),
            row: binding("orders", "other"),
        }),
        "a change of an asset's domain",
    );
    refused(
        &mut store,
        part(PartitionMutation::PutAssetPartition {
            expect_generation: Some(4),
            row: binding("orders", "regions"),
        }),
        "a binding update at a stale generation",
    );
    refused(
        &mut store,
        part(PartitionMutation::InsertRunPartition(selection(
            "r", "regions", 0,
        ))),
        "a selection at revision 0",
    );
    let mut unbound = bound("r", "a", "eu", "src");
    unbound.commit = None;
    refused(
        &mut store,
        part(PartitionMutation::InsertAssetInput(unbound)),
        "a bound input without its commit",
    );
    let mut slotted = bound("r", "a", "eu", "src");
    slotted.state = AssetInputState::Empty;
    refused(
        &mut store,
        part(PartitionMutation::InsertAssetInput(slotted)),
        "an empty input with a slot",
    );
    write(
        &mut store,
        vec![part(PartitionMutation::InsertAssetInput(bound(
            "r", "a", "eu", "src",
        )))],
    )
    .unwrap();
    refused(
        &mut store,
        part(PartitionMutation::InsertAssetInput(bound(
            "r", "a", "eu", "other",
        ))),
        "a second pin of one input slice",
    );
    refused(
        &mut store,
        part(PartitionMutation::InsertEvaluationBatch(batch("b2", 3, 3))),
        "an empty evaluation batch",
    );
    refused(
        &mut store,
        part(PartitionMutation::InsertEvaluationBatch(batch("b1", 1, 2))),
        "a second batch of one name",
    );
    refused(
        &mut store,
        part(PartitionMutation::SetExportedEvaluation {
            automation: "watch".into(),
            expect: 0,
            exported: 3,
        }),
        "an export past the automation's evaluation",
    );
    refused(
        &mut store,
        part(PartitionMutation::SetExportedEvaluation {
            automation: "watch".into(),
            expect: 1,
            exported: 2,
        }),
        "an export at a stale watermark",
    );
    refused(
        &mut store,
        Mutation::InsertMaterialization(MaterializationRow {
            coverage: Coverage::Empty,
            ..record("r", Some("eu"), 1, 0)
        }),
        "an empty slice record with a value",
    );
    // Run rows go only with their run's expiry.
    write(
        &mut store,
        vec![
            part(PartitionMutation::InsertRunPartition(selection(
                "r", "regions", 1,
            ))),
            order(OrderMutation::InsertOrderMember(occupant(
                "r", "a", "daily", "1",
            ))),
            order(OrderMutation::InsertOrderDecision(decision(
                "r",
                "a",
                OrderDecisionKind::Admitted,
            ))),
        ],
    )
    .unwrap();
    for table in [
        RunTable::RunPartition,
        RunTable::AssetInput,
        RunTable::OrderMember,
        RunTable::OrderDecision,
    ] {
        refused(
            &mut store,
            Mutation::DeleteRunRows {
                run: "r".into(),
                table,
                limit: 10,
            },
            "a run row delete of a run that is not expiring",
        );
    }
}

fn slice_records<B: Backend>(h: &mut Harness<B>) {
    let _ = h.engine();
    let mut store = h.connect();
    write(
        &mut store,
        vec![
            Mutation::InsertMaterialization(record("r1", Some("d1"), 10, 100)),
            Mutation::InsertMaterialization(record("r1", Some("d2"), 10, 200)),
            Mutation::InsertMaterialization(record("r2", Some("d1"), 20, 100)),
            Mutation::InsertMaterialization(MaterializationRow {
                slot: String::new(),
                size: 0,
                coverage: Coverage::Empty,
                ..record("r2", Some("d3"), 20, 300)
            }),
        ],
    )
    .unwrap();
    read(&mut store, |tx| {
        let newest = tx.load_slice_records("orders", &["d1".into(), "d3".into(), "dx".into()])?;
        let mut commits: Vec<(Option<String>, String, Coverage)> = newest
            .into_iter()
            .map(|row| (row.partition, row.commit, row.coverage))
            .collect();
        commits.sort();
        assert_eq!(
            commits,
            [
                (Some("d1".into()), "r2-a".into(), Coverage::Value),
                (Some("d3".into()), "r2-a".into(), Coverage::Empty),
            ]
        );
        let range = |rows: Vec<MaterializationRow>| -> Vec<(i64, String)> {
            rows.into_iter()
                .map(|row| (row.order_key, row.partition.unwrap_or_default()))
                .collect()
        };
        assert_eq!(
            range(tx.load_slice_range("orders", 100, 300, None, 10)?),
            [(100, "d1".into()), (200, "d2".into())]
        );
        assert_eq!(
            range(tx.load_slice_range("orders", 100, 400, Some((100, "d1")), 1)?),
            [(200, "d2".into())]
        );
        // Records without a binding of their asset disagree with it.
        assert_eq!(tx.load_slice_mismatches(10)?, ["orders"]);
        Ok(())
    });
    write(
        &mut store,
        vec![
            part(PartitionMutation::PutDomain {
                expect_revision: None,
                row: domain("days", DomainKind::Time, 1),
            }),
            part(PartitionMutation::PutAssetPartition {
                expect_generation: None,
                row: binding("orders", "days"),
            }),
        ],
    )
    .unwrap();
    read(&mut store, |tx| {
        assert!(tx.load_slice_mismatches(10)?.is_empty());
        Ok(())
    });
}

fn order_round_trip<B: Backend>(h: &mut Harness<B>) {
    let _ = h.engine();
    let mut store = h.connect();
    let pass = OrderMarkRow {
        stream: "daily".into(),
        position: "2026-01-02".into(),
        action: OrderMarkAction::Pass,
        value: None,
        actor: "ops".into(),
        explanation: "late data".into(),
        record_digest: blob_digest(b"pass"),
        at_ms: 30,
    };
    let start = OrderMarkRow {
        position: String::new(),
        action: OrderMarkAction::Start,
        value: Some("2026-01-01".into()),
        record_digest: blob_digest(b"start"),
        at_ms: 10,
        ..pass.clone()
    };
    write(
        &mut store,
        vec![
            order(OrderMutation::PutOrderStream {
                expect_revision: None,
                row: stream("daily"),
            }),
            order(OrderMutation::PutOrderUnit {
                expect_revision: None,
                row: unit("daily", "2026-01-01"),
            }),
            order(OrderMutation::PutOrderUnit {
                expect_revision: None,
                row: unit("daily", "2026-01-02"),
            }),
            order(OrderMutation::InsertOrderMark(pass.clone())),
            order(OrderMutation::InsertOrderMark(start.clone())),
            order(OrderMutation::InsertOrderMember(occupant(
                "r",
                "a",
                "daily",
                "2026-01-02",
            ))),
            order(OrderMutation::InsertOrderDecision(decision(
                "r",
                "a",
                OrderDecisionKind::Admitted,
            ))),
        ],
    )
    .unwrap();
    // A second put of an existing row is a no-op; an accepted success
    // updates the unit at its revision.
    let mut moved = stream("daily");
    moved.start = Some("2026-01-02".into());
    moved.revision = 1;
    let owned = accepted("daily", "2026-01-01", "r", 1);
    write(
        &mut store,
        vec![
            order(OrderMutation::PutOrderStream {
                expect_revision: None,
                row: moved.clone(),
            }),
            order(OrderMutation::PutOrderUnit {
                expect_revision: None,
                row: unit("daily", "2026-01-01"),
            }),
            order(OrderMutation::PutOrderUnit {
                expect_revision: Some(0),
                row: owned.clone(),
            }),
        ],
    )
    .unwrap();
    read(&mut store, |tx| {
        assert_eq!(tx.load_order_stream("daily")?, Some(stream("daily")));
        Ok(())
    });
    write(
        &mut store,
        vec![order(OrderMutation::PutOrderStream {
            expect_revision: Some(0),
            row: moved.clone(),
        })],
    )
    .unwrap();
    refused(
        &mut store,
        order(OrderMutation::PutOrderStream {
            expect_revision: Some(0),
            row: moved.clone(),
        }),
        "a stream update at a stale revision",
    );
    refused(
        &mut store,
        order(OrderMutation::PutOrderUnit {
            expect_revision: Some(0),
            row: accepted("daily", "2026-01-01", "r", 2),
        }),
        "a unit update at a stale revision",
    );
    refused(
        &mut store,
        order(OrderMutation::PutOrderUnit {
            expect_revision: Some(1),
            row: OrderUnitRow {
                label: "renamed".into(),
                ..accepted("daily", "2026-01-01", "r", 2)
            },
        }),
        "a relabelled unit",
    );
    refused(
        &mut store,
        order(OrderMutation::PutOrderUnit {
            expect_revision: None,
            row: accepted("daily", "2026-01-09", "r", 0),
        }),
        "a unit inserted with facts",
    );
    refused(
        &mut store,
        order(OrderMutation::PutOrderUnit {
            expect_revision: Some(1),
            row: OrderUnitRow {
                run: None,
                ..accepted("daily", "2026-01-01", "r", 2)
            },
        }),
        "a unit with part of its evidence",
    );
    refused(
        &mut store,
        order(OrderMutation::InsertOrderMark(OrderMarkRow {
            value: None,
            ..start.clone()
        })),
        "a start mark without its value",
    );
    refused(
        &mut store,
        order(OrderMutation::InsertOrderMark(pass.clone())),
        "a second mark of one record",
    );
    refused(
        &mut store,
        order(OrderMutation::InsertOrderMember(occupant(
            "r",
            "a",
            "daily",
            "2026-01-02",
        ))),
        "a second occupancy of one unit",
    );
    refused(
        &mut store,
        order(OrderMutation::InsertOrderDecision(OrderDecisionRow {
            gates: "x".repeat(MAX_GATE_DECISION + 1),
            ..decision("r", "a", OrderDecisionKind::Skipped)
        })),
        "a decision past its gate bound",
    );
    read(&mut store, |tx| {
        assert_eq!(tx.load_order_stream("daily")?, Some(moved.clone()));
        assert_eq!(tx.load_order_streams(None, 10)?, vec![moved.clone()]);
        assert_eq!(tx.load_order_stream_names(None, 10)?, ["daily"]);
        assert_eq!(
            tx.load_order_units("daily", None, 10)?,
            vec![owned.clone(), unit("daily", "2026-01-02")]
        );
        assert_eq!(
            tx.load_order_units("daily", Some("2026-01-01"), 10)?,
            vec![unit("daily", "2026-01-02")]
        );
        assert_eq!(
            tx.load_order_marks("daily")?,
            vec![start.clone(), pass.clone()]
        );
        assert_eq!(
            tx.load_order_members("r", None)?,
            vec![occupant("r", "a", "daily", "2026-01-02")]
        );
        assert_eq!(
            tx.load_order_decisions("r", Some("a"))?,
            vec![decision("r", "a", OrderDecisionKind::Admitted)]
        );
        assert!(tx.load_order_decisions("r", Some("b"))?.is_empty());
        Ok(())
    });
    assert_eq!(parse_facts(&facts_text(&owned.facts)), Some(owned.facts));
    assert_eq!(parse_facts("[\"succeeded\",\"checked\"]"), None);
}

fn gate_standing<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(&plan_of(vec![task("a")]), &request("live"))
        .unwrap();
    let mut store = h.connect();
    let record = record("src", Some("d1"), 10, 100);
    write(
        &mut store,
        vec![
            order(OrderMutation::PutOrderStream {
                expect_revision: None,
                row: stream("daily"),
            }),
            order(OrderMutation::PutOrderUnit {
                expect_revision: None,
                row: unit("daily", "2026-01-01"),
            }),
            order(OrderMutation::PutOrderUnit {
                expect_revision: None,
                row: unit("daily", "2026-01-03"),
            }),
            order(OrderMutation::InsertOrderMember(occupant(
                &run.run,
                "a",
                "daily",
                "2026-01-03",
            ))),
            Mutation::InsertMaterialization(record.clone()),
        ],
    )
    .unwrap();
    let query = GateQuery {
        streams: vec![
            StreamLeaf {
                stream: "daily".into(),
                unit: UnitLookup::At("2026-01-03".into()),
            },
            StreamLeaf {
                stream: "daily".into(),
                unit: UnitLookup::Before("2026-01-03".into()),
            },
            StreamLeaf {
                stream: "daily".into(),
                unit: UnitLookup::Before("2026-01-01".into()),
            },
            StreamLeaf {
                stream: "missing".into(),
                unit: UnitLookup::At("2026-01-01".into()),
            },
        ],
        assets: vec![
            AssetLeaf {
                asset: "orders".into(),
                partition: Some("d1".into()),
            },
            AssetLeaf {
                asset: "orders".into(),
                partition: Some("d2".into()),
            },
        ],
    };
    let mut tx = store.begin(Intent::Write).unwrap();
    let gate = tx.load_gate(&query).unwrap();
    let occupied = |standing: &StreamStanding| -> Vec<(InvocationState, i64)> {
        standing
            .occupancy
            .iter()
            .copied()
            .filter(|(_, count)| *count > 0)
            .collect()
    };
    assert_eq!(gate.streams.len(), 4);
    assert_eq!(gate.streams[0].stream, Some(stream("daily")));
    assert_eq!(gate.streams[0].unit, Some(unit("daily", "2026-01-03")));
    assert_eq!(occupied(&gate.streams[0]), [(InvocationState::Ready, 1)]);
    assert_eq!(gate.streams[1].unit, Some(unit("daily", "2026-01-01")));
    assert!(occupied(&gate.streams[1]).is_empty());
    assert_eq!(gate.streams[2].unit, None);
    assert_eq!(gate.streams[3].stream, None);
    assert_eq!(gate.streams[3].unit, None);
    assert_eq!(gate.assets.len(), 2);
    assert_eq!(gate.assets[0].materialization, Some(record));
    assert!(gate.assets[0].checks.is_empty());
    assert!(!gate.assets[0].reserved);
    assert_eq!(gate.assets[1].materialization, None);
    // Nothing waits later than now: the wake changes no row.
    tx.apply(vec![order(OrderMutation::WakeGated {
        stream: "daily".into(),
        after: "2026-01-01".into(),
        limit: 10,
        now_ms: 0,
    })])
    .unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
}

fn retention_guards<B: Backend>(h: &mut Harness<B>) {
    let mut e = super::retention::engine(h, 256);
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![task("a")]);
    for name in ["old", "src", "new"] {
        let run = e.submit(&plan, &request(name)).unwrap();
        finish(&mut e, &worker, &run, &[]);
        h.controls.advance(SLACK);
    }
    let waiting = e.submit(&plan, &request("wait")).unwrap();
    let mut store = h.connect();
    write(
        &mut store,
        vec![
            // `new` supersedes `old` in d1; `src` is current in d2.
            Mutation::InsertMaterialization(record("old", Some("d1"), 10, 1)),
            Mutation::InsertMaterialization(record("src", Some("d2"), 20, 2)),
            Mutation::InsertMaterialization(record("new", Some("d1"), 30, 1)),
            // The unfinished run pinned `old`'s record.
            part(PartitionMutation::InsertAssetInput(bound(
                &waiting.run,
                "a",
                "d1",
                "old",
            ))),
            part(PartitionMutation::InsertRunPartition(selection(
                "src", "days", 1,
            ))),
            part(PartitionMutation::InsertAssetInput(bound(
                "src", "a", "d2", "old",
            ))),
            order(OrderMutation::InsertOrderMember(occupant(
                "src",
                "a",
                "daily",
                "2026-01-01",
            ))),
            order(OrderMutation::InsertOrderDecision(decision(
                "src",
                "a",
                OrderDecisionKind::Admitted,
            ))),
        ],
    )
    .unwrap();
    apply_policy(&mut e, vec![rule("keep-last", json!(1))]);
    assert_eq!(kept(&mut e, "old"), vec![Reason::PendingConsumer]);
    assert_eq!(kept(&mut e, "src"), vec![Reason::CurrentRecord]);
    // Opting out lets the current record's run go by the rules; a pending
    // consumer still keeps its source.
    apply_policy(
        &mut e,
        vec![
            rule("keep-last", json!(1)),
            rule("keep-current", json!(false)),
        ],
    );
    assert_eq!(kept(&mut e, "old"), vec![Reason::PendingConsumer]);
    let removed = retain_all(&mut e, &h.controls, &worker);
    assert_eq!(removed, ["src"]);
    read(&mut store, |tx| {
        assert!(tx.load_run_partitions("src")?.is_empty());
        assert!(tx.load_asset_inputs("src", None)?.is_empty());
        assert!(tx.load_order_members("src", None)?.is_empty());
        assert!(tx.load_order_decisions("src", None)?.is_empty());
        assert_eq!(tx.load_asset_inputs(&waiting.run, None)?.len(), 1);
        Ok(())
    });
}

fn restore_checks<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let run = e
        .submit(&plan_of(vec![task("a")]), &request("real"))
        .unwrap();
    finish(&mut e, &worker, &run, &[]);
    let mut store = h.connect();
    write(
        &mut store,
        vec![
            part(PartitionMutation::PutDomain {
                expect_revision: None,
                row: domain("regions", DomainKind::Static, 1),
            }),
            part(PartitionMutation::InsertDomainRevision(definition(
                "regions", 1,
            ))),
            part(PartitionMutation::InsertMember(member(
                "regions", "eu", 1, 0,
            ))),
            part(PartitionMutation::PutAssetPartition {
                expect_generation: None,
                row: binding("orders", "regions"),
            }),
            part(PartitionMutation::InsertRunPartition(selection(
                "real", "regions", 1,
            ))),
            part(PartitionMutation::InsertAssetInput(bound(
                "real", "a", "eu", "real",
            ))),
            order(OrderMutation::PutOrderStream {
                expect_revision: None,
                row: stream("daily"),
            }),
            order(OrderMutation::PutOrderUnit {
                expect_revision: None,
                row: unit("daily", "2026-01-01"),
            }),
            order(OrderMutation::PutOrderUnit {
                expect_revision: Some(0),
                row: accepted("daily", "2026-01-01", "real", 1),
            }),
            order(OrderMutation::InsertOrderMember(occupant(
                "real",
                "a",
                "daily",
                "2026-01-01",
            ))),
        ],
    )
    .unwrap();
    e.deactivate().unwrap();
    let report = e.validate_restore().unwrap();
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    write(
        &mut store,
        vec![
            part(PartitionMutation::InsertMember(member(
                "regions", "us", 5, 1,
            ))),
            part(PartitionMutation::PutAssetPartition {
                expect_generation: None,
                row: binding("events", "gone"),
            }),
            part(PartitionMutation::InsertRunPartition(selection(
                "real", "missing", 1,
            ))),
            part(PartitionMutation::InsertAssetInput(bound(
                "real", "a", "us", "lost",
            ))),
            order(OrderMutation::InsertOrderDecision(decision(
                "real",
                "ghost",
                OrderDecisionKind::Skipped,
            ))),
            order(OrderMutation::PutOrderUnit {
                expect_revision: None,
                row: unit("orphan", "1"),
            }),
            order(OrderMutation::PutOrderUnit {
                expect_revision: Some(0),
                row: accepted("orphan", "1", "lost", 1),
            }),
        ],
    )
    .unwrap();
    let report = e.validate_restore().unwrap();
    let mut problems = report.problems.clone();
    problems.sort();
    assert_eq!(
        problems,
        [
            "asset events: partition domain gone missing",
            "order stream orphan: missing for its units or marks",
            "order unit orphan/1: commit lost-a missing",
            "partition domain regions: a member names a revision above 1",
            "real/a: asset input orders bound to missing commit lost-a",
            "real/ghost: order decision without its invocation",
            "run real: partition domain missing has no revision 1",
        ]
    );
    assert!(matches!(e.activate_restored(), Err(Error::Invalid(_))));
}
