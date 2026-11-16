//! A20 finite reference bridge. No publication, repair or clock authority.
use flow_model::{
    Error, Limits,
    asset::AssetPayload,
    calendar::PinnedCalendar,
    partition::{MappingRelation, PartitionSubset, PinnedSpace},
    release::{self, PublishedBinding},
};
use flow_store::publication_map::{self, Change, MapBudget, NodeSource, VerifiedRoot};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs};
#[path="../src/ddl.rs"]
#[rustfmt::skip]
mod ddl;

fn limits() -> Limits {
    Limits {
        bytes: 1048576,
        nodes: 200000,
        depth: 64,
        integer_digits: 64,
    }
}
fn outcome<T: serde::Serialize>(result: Result<T, Error>) -> Value {
    match result {
        Ok(value) => json!({"ok":value}),
        Err(error) => json!({"error":error.0}),
    }
}
fn space(value: &Value) -> PinnedSpace {
    let record = AssetPayload::parse("partition_space", value, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    PinnedSpace::from_record(&record, limits()).unwrap()
}
fn relation(value: &Value, source: &PinnedSpace, target: &PinnedSpace) -> MappingRelation {
    let pairs = serde_json::from_value::<Vec<(usize, usize)>>(value.clone()).unwrap();
    MappingRelation::new(source, target, &pairs, limits()).unwrap()
}
fn selected(value: &Value, space: &PinnedSpace) -> PartitionSubset {
    PartitionSubset::new(
        space,
        &serde_json::from_value::<Vec<usize>>(value.clone()).unwrap(),
        limits(),
    )
    .unwrap()
}

fn relations(input: &Value) -> Value {
    let mut result = Vec::new();
    for case in input.as_array().unwrap() {
        let source = space(&case["source"]);
        let middle = space(&case["middle"]);
        let target = space(&case["target"]);
        let first = relation(&case["first"], &source, &middle);
        let second = relation(&case["second"], &middle, &target);
        let changed = selected(&case["changed"], &target);
        let mut charges = Vec::new();
        let joined = flow_core::partition::compose_with_meter(
            &first,
            &second,
            &source,
            &middle,
            &target,
            limits(),
            &mut |n| {
                charges.push(n);
                Ok(())
            },
        )
        .unwrap();
        let via_middle = flow_core::partition::inverse_with_meter(
            &second,
            &changed,
            &middle,
            &target,
            limits(),
            &mut |n| {
                charges.push(n);
                Ok(())
            },
        )
        .unwrap();
        let sequential = flow_core::partition::inverse_with_meter(
            &first,
            &via_middle,
            &source,
            &middle,
            limits(),
            &mut |n| {
                charges.push(n);
                Ok(())
            },
        )
        .unwrap();
        let mut inverse_cost = Vec::new();
        let composed = flow_core::partition::inverse_with_meter(
            &joined,
            &changed,
            &source,
            &target,
            limits(),
            &mut |n| {
                inverse_cost.push(n);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(composed, sequential);
        let cost: usize = inverse_cost.iter().sum();
        let mut boundaries = Vec::new();
        for allowance in [0, cost - 1, cost] {
            let mut remaining = allowance;
            let actual = flow_core::partition::inverse_with_meter(
                &joined,
                &changed,
                &source,
                &target,
                limits(),
                &mut |n| {
                    remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                    Ok(())
                },
            );
            if allowance == cost {
                assert_eq!(actual.as_ref().unwrap(), &composed);
            } else {
                assert_eq!(actual, Err(Error("RESOURCE_LIMIT")));
            }
            boundaries.push(outcome(actual));
        }
        let wrong = selected(&case["changed"], &source);
        let mismatch = flow_core::partition::inverse_with_meter(
            &joined,
            &wrong,
            &source,
            &target,
            limits(),
            &mut |_| Ok(()),
        );
        assert_eq!(mismatch, Err(Error("PARTITION_SPACE_REVISION_MISMATCH")));
        result.push(json!({"name":case["name"],"orientation":"consumer -> required producer; correction impact uses inverse",
            "first_pairs":first.pairs(),"second_pairs":second.pairs(),"composed_pairs":joined.pairs(),
            "mapped_indices":composed.member_indices(),"sequential_indices":sequential.member_indices(),
            "inverse_callback_work":cost,"composition_and_sequential_work":charges.iter().sum::<usize>(),
            "source_revision":source.id(),"target_revision":target.id(),"boundaries":boundaries,"revision_mismatch":outcome(mismatch)}));
    }
    json!(result)
}

fn calendars(input: &Value) -> Value {
    let mut result = Vec::new();
    for case in input.as_array().unwrap() {
        let bytes = serde_json::from_value::<Vec<u8>>(case["bytes"].clone()).unwrap();
        let start = case["start"].as_i64().unwrap();
        let end = case["end"].as_i64().unwrap();
        let mut charges = Vec::new();
        let built = PinnedCalendar::from_tzif(&bytes, start, end, limits(), &mut |n| {
            charges.push(n);
            Ok(())
        });
        if let Err(error) = built {
            result.push(json!({"name":case["name"],"construction_error":error.0}));
            continue;
        }
        let calendar = built.unwrap();
        let mut queries = Vec::new();
        for local in case["queries"].as_array().unwrap() {
            let local = local.as_i64().unwrap();
            let mut query_work = Vec::new();
            let resolved = calendar.resolve_local(local, &mut |n| {
                query_work.push(n);
                Ok(())
            });
            let cost = query_work.iter().sum::<usize>();
            let mut remaining = cost - 1;
            assert_eq!(
                calendar.resolve_local(local, &mut |n| {
                    remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                    Ok(())
                }),
                Err(Error("RESOURCE_LIMIT"))
            );
            queries.push(json!({"local":local,"outcome":outcome(resolved),"callback_work":cost}));
        }
        let cost = charges.iter().sum::<usize>();
        let mut remaining = cost - 1;
        assert!(matches!(
            PinnedCalendar::from_tzif(&bytes, start, end, limits(), &mut |n| {
                remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            }),
            Err(Error("RESOURCE_LIMIT"))
        ));
        result.push(json!({"name":case["name"],"contract_id":calendar.contract_id(),"source_digest":calendar.source_digest(),
            "construction_work":cost,"queries":queries,"scope":"PinnedCalendar candidates/refusals, not a temporal policy evaluator"}));
    }
    json!(result)
}

#[derive(Default)]
struct Memory {
    records: BTreeMap<String, Value>,
    work: usize,
    reads: usize,
}
impl NodeSource for Memory {
    fn read(&mut self, id: &str) -> Result<Value, Error> {
        self.reads += 1;
        self.records.get(id).cloned().ok_or(Error("MISSING_NODE"))
    }
    fn work(&mut self, units: usize) -> Result<(), Error> {
        self.work = self
            .work
            .checked_add(units)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
}
fn maps(input: &Value) -> Value {
    let budget = MapBudget {
        record_limits: limits(),
        max_work: 64000000,
        max_records: 16384,
        max_bytes: 16777216,
    };
    let mut memory = Memory::default();
    let mut root = VerifiedRoot::empty();
    let mut result = Vec::new();
    for batch in input.as_array().unwrap() {
        if batch["reset"] == true {
            memory = Memory::default();
            root = VerifiedRoot::empty();
        }
        let mut changes = Vec::new();
        for change in batch["changes"].as_array().unwrap() {
            changes.push(if change["kind"] == "PUT" {
                Change::Put(
                    serde_json::from_value::<PublishedBinding>(change["binding"].clone()).unwrap(),
                )
            } else {
                Change::Remove(serde_json::from_value(change["coordinate"].clone()).unwrap())
            });
        }
        let prepared = publication_map::prepare(&root, &changes, budget, &mut memory).unwrap();
        let stats = prepared.stats();
        let measured = json!({"node_reads":stats.node_reads,"work":stats.work,
            "prepared_records":stats.prepared_records,"prepared_bytes":stats.prepared_bytes});
        for record in prepared.records() {
            memory
                .records
                .insert(record["record_id"].as_str().unwrap().into(), record.clone());
        }
        root = prepared.root().clone();
        let before = memory.reads;
        let verified = publication_map::verify(root.manifest(), budget, &mut memory).unwrap();
        let verify_reads = memory.reads - before;
        let mut exported = Vec::new();
        let export = publication_map::export(&verified, budget, &mut memory, |binding| {
            exported.push(binding.clone());
            Ok(())
        })
        .unwrap();
        let mut reachable = BTreeMap::new();
        let mut pending = root.manifest().node_id.iter().cloned().collect::<Vec<_>>();
        let mut max_height = 0usize;
        let mut heights = root
            .manifest()
            .node_id
            .iter()
            .map(|id| (id.clone(), 0usize))
            .collect::<BTreeMap<_, _>>();
        while let Some(id) = pending.pop() {
            let record = memory.records[&id].clone();
            let height = heights[&id];
            max_height = max_height.max(height);
            if let release::PublicationNode::Branch { zero, one, .. } =
                release::parse_node(&record, limits()).unwrap()
            {
                for child in [zero, one] {
                    heights.insert(child.clone(), height + 1);
                    pending.push(child);
                }
            }
            reachable.insert(id, record);
        }
        let count = exported.len();
        assert_eq!(reachable.len(), if count == 0 { 0 } else { 2 * count - 1 });
        let max_key_bits = exported
            .iter()
            .map(|b| b.coordinate.key(limits()).unwrap().len() * 8)
            .max()
            .unwrap_or(0);
        assert!(max_height <= count.saturating_sub(1).min(max_key_bits));
        let flat_bytes = flow_model::identity::canonical(
            &serde_json::to_value(&exported).unwrap(),
            Limits {
                bytes: 16777216,
                ..limits()
            },
        )
        .unwrap()
        .len();
        result.push(json!({"name":batch["name"],"root":root.manifest().record(limits()).unwrap(),"export":exported,
            "reachable_records":reachable,"height":max_height,"max_key_bits":max_key_bits,"map_prepare":measured,
            "full_verify_node_reads":verify_reads,"full_export_node_reads":export.node_reads,"flat_value_bytes":flat_bytes,
            "scope":"In-memory native map preparation/verification, not native acceptance transaction cost"}));
    }
    json!(result)
}

fn main() {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    assert_eq!(args.len(), 3);
    let input: Value = serde_json::from_slice(&fs::read(&args[1]).unwrap()).unwrap();
    let output = match args[0].as_str() {
        "relations" => relations(&input),
        "calendars" => calendars(&input),
        "maps" => maps(&input),
        "checks" => json!(input.as_array().unwrap().iter().map(|case| {
            let contract=serde_json::from_value::<flow_model::check::CheckContract>(case["contract"].clone()).unwrap();
            let subjects=serde_json::from_value::<BTreeMap<String,Value>>(case["subjects"].clone()).unwrap();
            json!({"name":case["name"],"outcome":outcome(flow_core::check::evaluate(&contract,&subjects,limits()))})
        }).collect::<Vec<_>>()),
        "ddl" => json!(
            input
                .as_array()
                .unwrap()
                .iter()
                .map(|case| {
                    let actual = ddl::tokens(
                        case["sql"].as_str().unwrap(),
                        case["max_tokens"].as_u64().unwrap() as usize,
                        case["max_bytes"].as_u64().unwrap() as usize,
                    );
                    json!({"name":case["name"],"outcome":outcome(actual)})
                })
                .collect::<Vec<_>>()
        ),
        _ => panic!("unknown observer mode"),
    };
    fs::write(&args[2], serde_json::to_vec_pretty(&output).unwrap()).unwrap();
}
