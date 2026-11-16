//! Independent full-map oracle versus incremental immutable path copying.
use flow_model::{
    Error, Limits,
    asset::DeploymentScope,
    identity,
    release::{self, AssetCoordinate, PublicationNode, PublicationRoot, PublishedBinding},
};
use flow_store::publication_map::{self, Change, MapBudget, NodeSource, PreparedMap, VerifiedRoot};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 100000,
        integer_digits: 4096,
    }
}
fn budget() -> MapBudget {
    MapBudget {
        record_limits: limits(),
        max_work: 20_000_000,
        max_records: 10000,
        max_bytes: 16 * 1024 * 1024,
    }
}
fn id(domain: &str, n: usize) -> String {
    format!("{domain}:sha256:{n:064x}")
}
fn binding(n: usize) -> PublishedBinding {
    PublishedBinding {
        coordinate: AssetCoordinate {
            asset_key_id: id("asset_key", n),
            scope: DeploymentScope {
                name: vec!["production".to_owned()],
                account_scope: "local".to_owned(),
                resource_scope: "orders".to_owned(),
            },
            partition: None,
        },
        asset_binding_id: id("asset_binding", n + 100000),
        materialization_id: id("materialization", n + 200000),
        result_id: id("result", n + 300000),
    }
}

#[derive(Clone, Default)]
struct Memory {
    records: BTreeMap<String, Value>,
    reads: usize,
    work: usize,
    work_cap: Option<usize>,
    fail_zero: bool,
}
impl NodeSource for Memory {
    fn read(&mut self, id: &str) -> Result<Value, Error> {
        self.reads += 1;
        self.records
            .get(id)
            .cloned()
            .ok_or(Error("PUBLICATION_NODE_NOT_FOUND"))
    }
    fn work(&mut self, units: usize) -> Result<(), Error> {
        self.work = self
            .work
            .checked_add(units)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if self.work_cap.is_some_and(|cap| self.work > cap) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if units == 0 && self.fail_zero {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        Ok(())
    }
}
impl Memory {
    fn install(&mut self, prepared: &PreparedMap) {
        for record in prepared.records() {
            let id = record["record_id"].as_str().unwrap().to_owned();
            if let Some(old) = self.records.insert(id, record.clone()) {
                assert_eq!(old, *record);
            }
        }
    }
    fn insert(&mut self, node: PublicationNode) -> String {
        let record = node.record(limits()).unwrap();
        let id = record["record_id"].as_str().unwrap().to_owned();
        self.records.insert(id.clone(), record);
        id
    }
}

// This oracle reconstructs from the complete sorted logical map on every call.
// It shares only the public encoding/record primitives, not incremental paths.
fn reference(values: &BTreeMap<Vec<u8>, PublishedBinding>) -> PublicationRoot {
    fn subtree(rows: &[(&Vec<u8>, &PublishedBinding)]) -> PublicationNode {
        if rows.len() == 1 {
            return PublicationNode::Leaf {
                binding: rows[0].1.clone(),
            };
        }
        let bit = release::first_difference(rows[0].0, rows[rows.len() - 1].0)
            .unwrap()
            .unwrap();
        let boundary = rows
            .iter()
            .position(|(key, _)| release::bit_at(key, bit).unwrap())
            .unwrap();
        assert!(boundary > 0);
        let zero = subtree(&rows[..boundary]);
        let one = subtree(&rows[boundary..]);
        PublicationNode::Branch {
            bit,
            prefix_hex: identity::hex(&release::prefix(rows[0].0, bit).unwrap()),
            zero: zero.id(limits()).unwrap(),
            one: one.id(limits()).unwrap(),
            entries: rows.len().to_string(),
        }
    }
    if values.is_empty() {
        return PublicationRoot::empty();
    }
    PublicationRoot {
        format: release::FORMAT.to_owned(),
        node_id: Some(
            subtree(&values.iter().collect::<Vec<_>>())
                .id(limits())
                .unwrap(),
        ),
        entry_count: values.len().to_string(),
    }
}
fn exported(root: &VerifiedRoot, source: &mut Memory) -> BTreeMap<Vec<u8>, PublishedBinding> {
    let mut result = BTreeMap::new();
    publication_map::export(root, budget(), source, |binding| {
        assert!(
            result
                .insert(binding.coordinate.key(limits())?, binding.clone())
                .is_none()
        );
        Ok(())
    })
    .unwrap();
    result
}
fn reachable(root: &PublicationRoot, source: &Memory) -> BTreeSet<String> {
    let mut seen = BTreeSet::new();
    let mut pending = root.node_id.iter().cloned().collect::<Vec<_>>();
    while let Some(id) = pending.pop() {
        assert!(seen.insert(id.clone()));
        if let PublicationNode::Branch { zero, one, .. } =
            release::parse_node(&source.records[&id], limits()).unwrap()
        {
            pending.push(zero);
            pending.push(one);
        }
    }
    seen
}

#[test]
fn permutations_batchings_replacements_deletion_and_export_match_full_oracle() {
    let values = (0..24)
        .map(|n| (binding(n).coordinate.key(limits()).unwrap(), binding(n)))
        .collect::<BTreeMap<_, _>>();
    let expected = reference(&values);
    for order in [
        (0..24).collect::<Vec<_>>(),
        (0..24).rev().collect(),
        (0..24).map(|n| n * 7 % 24).collect(),
    ] {
        let mut source = Memory::default();
        let mut root = VerifiedRoot::empty();
        for group in order.chunks(5) {
            let prepared = publication_map::prepare(
                &root,
                &group
                    .iter()
                    .map(|n| Change::Put(binding(*n)))
                    .collect::<Vec<_>>(),
                budget(),
                &mut source,
            )
            .unwrap();
            source.install(&prepared);
            root = prepared.root().clone();
        }
        assert_eq!(root.manifest(), &expected);
        assert_eq!(exported(&root, &mut source), values);
        let mut changed = binding(7);
        changed.materialization_id = id("materialization", 999999);
        let prepared = publication_map::prepare(
            &root,
            &[
                Change::Put(changed.clone()),
                Change::Remove(binding(4).coordinate),
            ],
            budget(),
            &mut source,
        )
        .unwrap();
        source.install(&prepared);
        let changed_root = prepared.root().clone();
        let mut changed_values = values.clone();
        changed_values.remove(&binding(4).coordinate.key(limits()).unwrap());
        changed_values.insert(changed.coordinate.key(limits()).unwrap(), changed);
        assert_eq!(changed_root.manifest(), &reference(&changed_values));
        assert_eq!(exported(&root, &mut source), values);
        assert_eq!(exported(&changed_root, &mut source), changed_values);
        let prepared = publication_map::prepare(
            &changed_root,
            &[Change::Put(binding(4)), Change::Put(binding(7))],
            budget(),
            &mut source,
        )
        .unwrap();
        assert_eq!(prepared.root().manifest(), &expected);
    }
}

#[test]
fn one_update_preserves_shared_nodes_and_observably_avoids_full_map_copying() {
    let mut source = Memory::default();
    let prepared = publication_map::prepare(
        &VerifiedRoot::empty(),
        &(0..2048)
            .map(|n| Change::Put(binding(n)))
            .collect::<Vec<_>>(),
        budget(),
        &mut source,
    )
    .unwrap();
    assert_eq!(prepared.stats().prepared_records, 4096);
    source.install(&prepared);
    let previous = prepared.root().clone();
    let before = reachable(previous.manifest(), &source);
    let mut changed = binding(1024);
    changed.materialization_id = id("materialization", 999999);
    let update = publication_map::prepare(
        &previous,
        &[Change::Put(changed.clone())],
        budget(),
        &mut source,
    )
    .unwrap();
    assert!(update.stats().prepared_records < 64, "{:?}", update.stats());
    assert!(update.stats().node_reads < 128, "{:?}", update.stats());
    source.install(&update);
    let current = update.root().clone();
    let after = reachable(current.manifest(), &source);
    assert!(before.intersection(&after).count() > 4000);
    assert_eq!(
        publication_map::lookup(&previous, &binding(1024).coordinate, budget(), &mut source)
            .unwrap(),
        Some(binding(1024))
    );
    assert_eq!(
        publication_map::lookup(&current, &changed.coordinate, budget(), &mut source).unwrap(),
        Some(changed)
    );
    // A reachability/retention oracle, not native GC qualification: both pinned
    // roots keep every shared descendant even after unrelated metadata is removed.
    let retained = before.union(&after).cloned().collect::<BTreeSet<_>>();
    source.records.retain(|id, _| retained.contains(id));
    publication_map::verify(previous.manifest(), budget(), &mut source).unwrap();
    publication_map::verify(current.manifest(), budget(), &mut source).unwrap();
}

#[test]
fn missing_wrong_child_noncanonical_split_and_stale_count_are_not_hash_only_proofs() {
    let mut source = Memory::default();
    let prepared = publication_map::prepare(
        &VerifiedRoot::empty(),
        &[Change::Put(binding(1)), Change::Put(binding(2))],
        budget(),
        &mut source,
    )
    .unwrap();
    source.install(&prepared);
    let root = prepared.root().clone();
    let root_id = root.manifest().node_id.as_ref().unwrap();
    let node = release::parse_node(&source.records[root_id], limits()).unwrap();
    let PublicationNode::Branch { bit, zero, one, .. } = &node else {
        panic!("two leaves require a branch");
    };
    let mut missing = source.clone();
    missing.records.remove(zero);
    assert!(publication_map::verify(root.manifest(), budget(), &mut missing).is_err());
    let mut wrong = source.clone();
    wrong
        .records
        .insert(zero.clone(), source.records[one].clone());
    assert!(publication_map::verify(root.manifest(), budget(), &mut wrong).is_err());
    let zero_node = release::parse_node(&source.records[zero], limits()).unwrap();
    let (key, _) = zero_node.prefix(limits()).unwrap();
    let bad = PublicationNode::Branch {
        bit: bit + 1,
        prefix_hex: identity::hex(&release::prefix(&key, bit + 1).unwrap()),
        zero: zero.clone(),
        one: one.clone(),
        entries: "2".to_owned(),
    };
    let mut wrong = source.clone();
    let id = wrong.insert(bad);
    let noncanonical = PublicationRoot {
        format: release::FORMAT.to_owned(),
        node_id: Some(id),
        entry_count: "2".to_owned(),
    };
    assert!(matches!(
        publication_map::verify(&noncanonical, budget(), &mut wrong),
        Err(Error("NONCANONICAL_PUBLICATION_NODE"))
    ));
    let mut stale = root.manifest().clone();
    stale.entry_count = "3".to_owned();
    assert!(matches!(
        publication_map::verify(&stale, budget(), &mut source),
        Err(Error("PUBLICATION_COUNT_MISMATCH"))
    ));
}

#[test]
fn duplicate_late_invalid_and_exhausted_budgets_preserve_inputs_and_backend() {
    let base = VerifiedRoot::empty();
    let mut source = Memory::default();
    let original = source.records.clone();
    assert!(matches!(
        publication_map::prepare(
            &base,
            &[
                Change::Put(binding(1)),
                Change::Remove(binding(1).coordinate)
            ],
            budget(),
            &mut source
        ),
        Err(Error("DUPLICATE_PUBLICATION_COORDINATE"))
    ));
    assert_eq!(source.reads, 0);
    let mut invalid = binding(2);
    invalid.result_id = "not-a-result".to_owned();
    assert!(
        publication_map::prepare(
            &base,
            &[Change::Put(binding(1)), Change::Put(invalid)],
            budget(),
            &mut source
        )
        .is_err()
    );
    assert_eq!(source.reads, 0);
    assert_eq!(source.records, original);
    assert_eq!(base.manifest(), &PublicationRoot::empty());
    let first =
        publication_map::prepare(&base, &[Change::Put(binding(1))], budget(), &mut source).unwrap();
    for bound in [
        MapBudget {
            max_records: first.stats().prepared_records - 1,
            ..budget()
        },
        MapBudget {
            max_bytes: first.stats().prepared_bytes - 1,
            ..budget()
        },
        MapBudget {
            max_work: 1,
            ..budget()
        },
    ] {
        assert!(matches!(
            publication_map::prepare(&base, &[Change::Put(binding(1))], bound, &mut source),
            Err(Error("RESOURCE_LIMIT"))
        ));
        assert_eq!(source.records, original);
    }
    let exact = MapBudget {
        max_records: first.stats().prepared_records,
        max_bytes: first.stats().prepared_bytes,
        ..budget()
    };
    publication_map::prepare(&base, &[Change::Put(binding(1))], exact, &mut source).unwrap();
    source.work = 0;
    source.work_cap = Some(1);
    assert!(matches!(
        publication_map::prepare(&base, &[Change::Put(binding(1))], budget(), &mut source),
        Err(Error("RESOURCE_LIMIT"))
    ));
}

#[test]
fn independently_derived_multilevel_branch_bytes_and_roots_match_preparation() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../contracts/candidate_map/branch-vectors-v1.json"
    ))
    .unwrap();
    let bindings: Vec<PublishedBinding> =
        serde_json::from_value(vectors["bindings"].clone()).unwrap();
    let mut expected = BTreeMap::new();
    for (index, binding) in bindings.iter().enumerate() {
        let record = PublicationNode::Leaf {
            binding: binding.clone(),
        }
        .record(limits())
        .unwrap();
        assert_eq!(record["record_id"], vectors["leaf_ids"][index]);
        expected.insert(record["record_id"].as_str().unwrap().to_owned(), record);
    }
    let mut aligned = false;
    let mut unaligned = false;
    for record in vectors["branches"].as_array().unwrap() {
        let node = release::parse_node(record, limits()).unwrap();
        let PublicationNode::Branch { bit, .. } = node else {
            panic!("branch golden");
        };
        aligned |= bit % 8 == 0;
        unaligned |= bit % 8 != 0;
        expected.insert(
            record["record_id"].as_str().unwrap().to_owned(),
            record.clone(),
        );
    }
    assert!(aligned && unaligned);
    expected.insert(
        vectors["root"]["record_id"].as_str().unwrap().to_owned(),
        vectors["root"].clone(),
    );
    let mut source = Memory::default();
    let prepared = publication_map::prepare(
        &VerifiedRoot::empty(),
        &bindings
            .into_iter()
            .rev()
            .map(Change::Put)
            .collect::<Vec<_>>(),
        budget(),
        &mut source,
    )
    .unwrap();
    assert_eq!(
        prepared.root().manifest().record(limits()).unwrap(),
        vectors["root"]
    );
    assert_eq!(
        prepared
            .records()
            .iter()
            .map(|record| (
                record["record_id"].as_str().unwrap().to_owned(),
                record.clone()
            ))
            .collect::<BTreeMap<_, _>>(),
        expected
    );
    source.install(&prepared);
    publication_map::verify(prepared.root().manifest(), budget(), &mut source).unwrap();
}

#[test]
fn empty_singleton_absent_and_batched_mixed_deletions_match_the_flat_oracle() {
    let mut source = Memory::default();
    let empty = VerifiedRoot::empty();
    let prepared = publication_map::prepare(&empty, &[], budget(), &mut source).unwrap();
    assert_eq!(prepared.root().manifest(), empty.manifest());
    source.install(&prepared);
    let singleton =
        publication_map::prepare(&empty, &[Change::Put(binding(0))], budget(), &mut source)
            .unwrap();
    source.install(&singleton);
    let single = singleton.root().clone();
    for changes in [
        vec![],
        vec![Change::Put(binding(0))],
        vec![Change::Remove(binding(1).coordinate)],
    ] {
        let prepared = publication_map::prepare(&single, &changes, budget(), &mut source).unwrap();
        assert_eq!(prepared.root().manifest(), single.manifest());
    }
    let removed = publication_map::prepare(
        &single,
        &[Change::Remove(binding(0).coordinate)],
        budget(),
        &mut source,
    )
    .unwrap();
    assert_eq!(removed.root().manifest(), empty.manifest());
    source.install(&removed);
    let two = publication_map::prepare(
        &empty,
        &[Change::Put(binding(0)), Change::Put(binding(1))],
        budget(),
        &mut source,
    )
    .unwrap();
    source.install(&two);
    for removed in [0, 1] {
        let prepared = publication_map::prepare(
            two.root(),
            &[Change::Remove(binding(removed).coordinate)],
            budget(),
            &mut source,
        )
        .unwrap();
        source.install(&prepared);
        let values = BTreeMap::from([(
            binding(1 - removed).coordinate.key(limits()).unwrap(),
            binding(1 - removed),
        )]);
        assert_eq!(prepared.root().manifest(), &reference(&values));
        publication_map::verify(prepared.root().manifest(), budget(), &mut source).unwrap();
    }
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../contracts/candidate_map/branch-vectors-v1.json"
    ))
    .unwrap();
    let pool: Vec<PublishedBinding> = serde_json::from_value(vectors["bindings"].clone()).unwrap();
    let mut root = empty;
    let mut values = BTreeMap::new();
    let mut seed = 7u64;
    for round in 0..128 {
        let mut changes = Vec::new();
        for (index, binding) in pool.iter().enumerate() {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            match (seed >> 32) % 3 {
                0 => {}
                1 => {
                    changes.push(Change::Remove(binding.coordinate.clone()));
                    values.remove(&binding.coordinate.key(limits()).unwrap());
                }
                _ => {
                    let mut changed = binding.clone();
                    changed.materialization_id = id("materialization", 400000 + round * 4 + index);
                    changes.push(Change::Put(changed.clone()));
                    values.insert(changed.coordinate.key(limits()).unwrap(), changed);
                }
            }
        }
        let prepared = publication_map::prepare(&root, &changes, budget(), &mut source).unwrap();
        source.install(&prepared);
        root = prepared.root().clone();
        assert_eq!(root.manifest(), &reference(&values), "round={round}");
        publication_map::verify(root.manifest(), budget(), &mut source).unwrap();
        assert_eq!(exported(&root, &mut source), values);
    }
    let removed = publication_map::prepare(
        &root,
        &values
            .values()
            .map(|value| Change::Remove(value.coordinate.clone()))
            .collect::<Vec<_>>(),
        budget(),
        &mut source,
    )
    .unwrap();
    source.install(&removed);
    assert_eq!(removed.root().manifest(), &PublicationRoot::empty());
    publication_map::verify(removed.root().manifest(), budget(), &mut source).unwrap();
}

#[test]
fn post_preflight_callback_work_exact_bound_and_final_expiry_preserve_backend() {
    let mut source = Memory::default();
    let initial = publication_map::prepare(
        &VerifiedRoot::empty(),
        &(0..8).map(|n| Change::Put(binding(n))).collect::<Vec<_>>(),
        budget(),
        &mut source,
    )
    .unwrap();
    source.install(&initial);
    let original = source.records.clone();
    let mut changed = binding(3);
    changed.materialization_id = id("materialization", 888888);
    let changes = [Change::Put(changed.clone())];
    let input = changed.coordinate.key(limits()).unwrap().len()
        + identity::canonical(&serde_json::to_value(&changed).unwrap(), limits())
            .unwrap()
            .len();
    source.work = 0;
    source.reads = 0;
    let success =
        publication_map::prepare(initial.root(), &changes, budget(), &mut source).unwrap();
    let required = success.stats().work;
    assert!(required > input + 2);
    assert!(success.stats().prepared_records > 2);
    source.work = 0;
    source.reads = 0;
    source.work_cap = Some(input + 2);
    assert!(matches!(
        publication_map::prepare(initial.root(), &changes, budget(), &mut source),
        Err(Error("RESOURCE_LIMIT"))
    ));
    assert!(source.reads > 0);
    assert_eq!(source.records, original);
    source.work_cap = None;
    source.work = 0;
    publication_map::prepare(
        initial.root(),
        &changes,
        MapBudget {
            max_work: required,
            ..budget()
        },
        &mut source,
    )
    .unwrap();
    assert!(matches!(
        publication_map::prepare(
            initial.root(),
            &changes,
            MapBudget {
                max_work: required - 1,
                ..budget()
            },
            &mut source
        ),
        Err(Error("RESOURCE_LIMIT"))
    ));
    source.fail_zero = true;
    source.reads = 0;
    assert!(matches!(
        publication_map::prepare(initial.root(), &changes, budget(), &mut source),
        Err(Error("ARTIFACT_DEADLINE"))
    ));
    assert!(source.reads > 0);
    assert_eq!(source.records, original);
}

#[test]
fn streaming_export_is_partial_until_complete_and_late_failure_never_certifies_root() {
    let mut source = Memory::default();
    let prepared = publication_map::prepare(
        &VerifiedRoot::empty(),
        &(0..8).map(|n| Change::Put(binding(n))).collect::<Vec<_>>(),
        budget(),
        &mut source,
    )
    .unwrap();
    source.install(&prepared);
    let mut visits = 0;
    let stats = publication_map::export(prepared.root(), budget(), &mut source, |_| {
        visits += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(visits, 8);
    let mut partial = 0;
    assert!(matches!(
        publication_map::export(
            prepared.root(),
            MapBudget {
                max_work: stats.work - 1,
                ..budget()
            },
            &mut source,
            |_| {
                partial += 1;
                Ok(())
            }
        ),
        Err(Error("RESOURCE_LIMIT"))
    ));
    assert!(partial > 0 && partial < 8);
    let last = PublicationNode::Leaf {
        binding: binding(7),
    }
    .id(limits())
    .unwrap();
    source.records.remove(&last);
    let mut partial = 0;
    assert!(
        publication_map::export(prepared.root(), budget(), &mut source, |_| {
            partial += 1;
            Ok(())
        })
        .is_err()
    );
    assert!(partial > 0 && partial < 8);
    assert!(publication_map::verify(prepared.root().manifest(), budget(), &mut source).is_err());
}
