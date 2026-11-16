//! Canonical immutable radix updates. This module prepares records only; it has
//! no writer, acceptance, provider, GC or publication authority.
use flow_model::{
    Error, Limits, identity,
    release::{self, AssetCoordinate, PublicationNode, PublicationRoot, PublishedBinding},
};
use serde_json::Value;
use std::collections::BTreeMap;

/// The native adapter must hold its content/reader guard and charge the same
/// operation meter in `work`. A different backend cannot make a malformed or
/// wrong-ID record pass the model's independent content validation.
/// Bound variable-length record acquisition before allocating the returned Value,
/// and bind that fetch to the admitted length/revision. Post-read validation is
/// not an acquisition-memory bound and this trait grants no storage authority.
pub trait NodeSource {
    fn read(&mut self, id: &str) -> Result<Value, Error>;
    fn work(&mut self, units: usize) -> Result<(), Error>;
}

#[derive(Clone, Copy, Debug)]
/// Explicit finite buckets, not an aggregate RSS or wall-clock guarantee.
/// `record_limits` applies to each record. `max_bytes` separately caps input
/// charges (keys plus put bindings), optional cache retention, and prepared
/// records including the root. `max_records` caps cache capacity and prepared
/// records, not total traversal rows. `max_work` counts engine steps/input bytes;
/// it is not an instruction count for hashing, parsing or visitor code. Transient
/// path IDs, bounded record serialization and output conversion also allocate.
pub struct MapBudget {
    pub record_limits: Limits,
    pub max_work: usize,
    pub max_records: usize,
    pub max_bytes: usize,
}
#[derive(Clone, Debug)]
/// A backend-independent certificate of prior canonical structural verification,
/// not current availability, provenance, owner/cut eligibility or admission under
/// different record limits. Retain the baseline and install every prepared record
/// before relying on a certificate returned by `prepare`. Native acceptance must
/// completely validate/export under its current limits and retention guard.
pub struct VerifiedRoot {
    root: PublicationRoot,
}
impl VerifiedRoot {
    pub fn empty() -> Self {
        Self {
            root: PublicationRoot::empty(),
        }
    }
    pub fn manifest(&self) -> &PublicationRoot {
        &self.root
    }
}

#[derive(Clone, Debug)]
pub enum Change {
    Put(PublishedBinding),
    Remove(AssetCoordinate),
}
impl Change {
    fn coordinate(&self) -> &AssetCoordinate {
        match self {
            Self::Put(binding) => &binding.coordinate,
            Self::Remove(coordinate) => coordinate,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct MapStats {
    pub node_reads: usize,
    pub work: usize,
    pub prepared_records: usize,
    pub prepared_bytes: usize,
}
pub struct PreparedMap {
    root: VerifiedRoot,
    records: Vec<Value>,
    stats: MapStats,
}
impl PreparedMap {
    pub fn root(&self) -> &VerifiedRoot {
        &self.root
    }
    pub fn records(&self) -> &[Value] {
        &self.records
    }
    pub fn stats(&self) -> &MapStats {
        &self.stats
    }
}

struct StagedNode {
    node: PublicationNode,
    record: Value,
    bytes: usize,
}

struct Engine<'a, S: NodeSource> {
    source: &'a mut S,
    budget: MapBudget,
    stats: MapStats,
    cache: BTreeMap<String, PublicationNode>,
    cache_bytes: usize,
    staged: BTreeMap<String, StagedNode>,
    staged_bytes: usize,
}
impl<'a, S: NodeSource> Engine<'a, S> {
    fn new(source: &'a mut S, budget: MapBudget) -> Result<Self, Error> {
        budget.record_limits.validate()?;
        if budget.max_work == 0 {
            return Err(Error("INVALID_MAP_BUDGET"));
        }
        Ok(Self {
            source,
            budget,
            stats: MapStats::default(),
            cache: BTreeMap::new(),
            cache_bytes: 0,
            staged: BTreeMap::new(),
            staged_bytes: 0,
        })
    }
    fn step(&mut self, units: usize) -> Result<(), Error> {
        self.stats.work = self
            .stats
            .work
            .checked_add(units)
            .filter(|n| *n <= self.budget.max_work)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        self.source.work(units)
    }
    fn read(&mut self, id: &str) -> Result<PublicationNode, Error> {
        self.step(1)?;
        flow_model::asset::content_ref(id, "publication_node")?;
        if let Some(staged) = self.staged.get(id) {
            return Ok(staged.node.clone());
        }
        if let Some(node) = self.cache.get(id) {
            return Ok(node.clone());
        }
        self.stats.node_reads = self
            .stats
            .node_reads
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let record = self.source.read(id)?;
        let node = release::parse_node(&record, self.budget.record_limits)?;
        if record["record_id"] != id {
            return Err(Error("PUBLICATION_CHILD_MISMATCH"));
        }
        let bytes = identity::canonical(&record, self.budget.record_limits)?.len();
        // Bounded optional cache, not a whole-map copy. Cache capacity never
        // changes correctness or turns a miss into a passing reference proof.
        if self.cache.len() < self.budget.max_records
            && self
                .cache_bytes
                .checked_add(bytes)
                .is_some_and(|n| n <= self.budget.max_bytes)
        {
            self.cache_bytes += bytes;
            self.cache.insert(id.to_owned(), node.clone());
        }
        Ok(node)
    }
    fn children(
        &mut self,
        node: &PublicationNode,
    ) -> Result<(PublicationNode, PublicationNode), Error> {
        let PublicationNode::Branch { zero, one, .. } = node else {
            return Err(Error("INVALID_PUBLICATION_NODE"));
        };
        let zero = self.read(zero)?;
        let one = self.read(one)?;
        node.validate_children(&zero, &one, self.budget.record_limits)?;
        Ok((zero, one))
    }
    fn remove_staged(&mut self, id: &str) {
        if let Some(staged) = self.staged.remove(id) {
            self.staged_bytes -= staged.bytes;
        }
    }
    fn stage(&mut self, node: PublicationNode) -> Result<String, Error> {
        self.step(1)?;
        let record = node.record(self.budget.record_limits)?;
        let id = record["record_id"]
            .as_str()
            .ok_or(Error("INVALID_PUBLICATION_RECORD"))?
            .to_owned();
        if let Some(previous) = self.staged.get(&id) {
            if previous.node != node {
                return Err(Error("IDENTITY_COLLISION"));
            }
            return Ok(id);
        }
        if let Some(previous) = self.cache.get(&id) {
            if previous != &node {
                return Err(Error("IDENTITY_COLLISION"));
            }
            return Ok(id);
        }
        let bytes = identity::canonical(&record, self.budget.record_limits)?.len();
        let total = self
            .staged_bytes
            .checked_add(bytes)
            .filter(|n| *n <= self.budget.max_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if self.staged.len() >= self.budget.max_records {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.staged.insert(
            id.clone(),
            StagedNode {
                node,
                record,
                bytes,
            },
        );
        self.staged_bytes = total;
        Ok(id)
    }
    fn fork(
        &mut self,
        old_id: &str,
        old: &PublicationNode,
        key: &[u8],
        binding: &PublishedBinding,
        bit: u32,
    ) -> Result<String, Error> {
        let leaf = PublicationNode::Leaf {
            binding: binding.clone(),
        };
        let leaf_id = self.stage(leaf.clone())?;
        let (zero, one, zero_node, one_node) = if release::bit_at(key, bit)? {
            (old_id.to_owned(), leaf_id, old.clone(), leaf)
        } else {
            (leaf_id, old_id.to_owned(), leaf, old.clone())
        };
        let entries = old
            .count()?
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string();
        let branch = PublicationNode::Branch {
            bit,
            prefix_hex: identity::hex(&release::prefix(key, bit)?),
            zero,
            one,
            entries,
        };
        branch.validate_children(&zero_node, &one_node, self.budget.record_limits)?;
        self.stage(branch)
    }
    fn update(
        &mut self,
        root: Option<String>,
        key: &[u8],
        change: &Change,
    ) -> Result<Option<String>, Error> {
        let mut path = Vec::new();
        let mut current = root;
        let replacement = loop {
            self.step(1)?;
            let Some(id) = &current else {
                break match change {
                    Change::Put(binding) => Some(self.stage(PublicationNode::Leaf {
                        binding: binding.clone(),
                    })?),
                    Change::Remove(_) => None,
                };
            };
            let node = self.read(id)?;
            match &node {
                PublicationNode::Leaf { binding } => {
                    let old_key = binding.coordinate.key(self.budget.record_limits)?;
                    if old_key == key {
                        match change {
                            Change::Put(replacement) if replacement == binding => break current,
                            Change::Put(replacement) => {
                                self.remove_staged(id);
                                break Some(self.stage(PublicationNode::Leaf {
                                    binding: replacement.clone(),
                                })?);
                            }
                            Change::Remove(_) => {
                                self.remove_staged(id);
                                break None;
                            }
                        }
                    }
                    break match change {
                        Change::Remove(_) => current,
                        Change::Put(binding) => Some(
                            self.fork(
                                id,
                                &node,
                                key,
                                binding,
                                release::first_difference(key, &old_key)?
                                    .ok_or(Error("IDENTITY_COLLISION"))?,
                            )?,
                        ),
                    };
                }
                PublicationNode::Branch {
                    bit,
                    prefix_hex,
                    zero,
                    one,
                    ..
                } => {
                    self.children(&node)?;
                    let prefix = release::decode_hex(prefix_hex)?;
                    if !release::has_prefix(key, &prefix, *bit)? {
                        break match change {
                            Change::Remove(_) => current,
                            Change::Put(binding) => Some(
                                self.fork(
                                    id,
                                    &node,
                                    key,
                                    binding,
                                    release::first_difference(key, &prefix)?
                                        .filter(|split| *split < *bit)
                                        .ok_or(Error("NONCANONICAL_PUBLICATION_NODE"))?,
                                )?,
                            ),
                        };
                    }
                    let side = release::bit_at(key, *bit)?;
                    path.push((id.clone(), side));
                    current = Some(if side { one.clone() } else { zero.clone() });
                }
            }
        };
        let mut replacement = replacement;
        while let Some((id, side)) = path.pop() {
            self.step(1)?;
            let node = self.read(&id)?;
            let PublicationNode::Branch {
                bit,
                prefix_hex,
                zero,
                one,
                ..
            } = node
            else {
                return Err(Error("NONCANONICAL_PUBLICATION_NODE"));
            };
            let (old_selected, sibling) = if side { (&one, &zero) } else { (&zero, &one) };
            let Some(child) = replacement else {
                self.remove_staged(&id);
                replacement = Some(sibling.clone());
                continue;
            };
            if &child == old_selected {
                replacement = Some(id);
                continue;
            }
            let child_node = self.read(&child)?;
            let sibling_node = self.read(sibling)?;
            let entries = child_node
                .count()?
                .checked_add(sibling_node.count()?)
                .ok_or(Error("RESOURCE_LIMIT"))?
                .to_string();
            let (zero, one, zero_node, one_node) = if side {
                (zero, child, sibling_node, child_node)
            } else {
                (child, one, child_node, sibling_node)
            };
            let branch = PublicationNode::Branch {
                bit,
                prefix_hex,
                zero,
                one,
                entries,
            };
            branch.validate_children(&zero_node, &one_node, self.budget.record_limits)?;
            self.remove_staged(&id);
            replacement = Some(self.stage(branch)?);
        }
        Ok(replacement)
    }
    fn walk(
        &mut self,
        root: &PublicationRoot,
        mut visit: impl FnMut(&PublishedBinding) -> Result<(), Error>,
    ) -> Result<(), Error> {
        root.validate(self.budget.record_limits)?;
        let mut pending = root.node_id.iter().cloned().collect::<Vec<_>>();
        let mut count = 0u64;
        let mut previous: Option<Vec<u8>> = None;
        if let Some(id) = &root.node_id
            && self.read(id)?.count()?.to_string() != root.entry_count
        {
            return Err(Error("PUBLICATION_COUNT_MISMATCH"));
        }
        while let Some(id) = pending.pop() {
            self.step(1)?;
            let node = self.read(&id)?;
            match &node {
                PublicationNode::Leaf { binding } => {
                    let key = binding.coordinate.key(self.budget.record_limits)?;
                    if previous.as_ref().is_some_and(|old| old >= &key) {
                        return Err(Error("NONCANONICAL_PUBLICATION_NODE"));
                    }
                    previous = Some(key);
                    count = count.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
                    visit(binding)?;
                }
                PublicationNode::Branch { zero, one, .. } => {
                    self.children(&node)?;
                    if pending
                        .len()
                        .checked_add(2)
                        .is_none_or(|n| n > self.budget.max_work)
                    {
                        return Err(Error("RESOURCE_LIMIT"));
                    }
                    pending.push(one.clone());
                    pending.push(zero.clone());
                }
            }
        }
        if count.to_string() != root.entry_count {
            return Err(Error("PUBLICATION_COUNT_MISMATCH"));
        }
        self.step(0)?;
        Ok(())
    }
}

/// Full structural verification is proportional to exported content. This
/// certificate is not acceptance, retention, availability or check authority.
pub fn verify(
    root: &PublicationRoot,
    budget: MapBudget,
    source: &mut impl NodeSource,
) -> Result<VerifiedRoot, Error> {
    let mut engine = Engine::new(source, budget)?;
    engine.walk(root, |_| Ok(()))?;
    Ok(VerifiedRoot { root: root.clone() })
}

pub fn prepare(
    base: &VerifiedRoot,
    changes: &[Change],
    budget: MapBudget,
    source: &mut impl NodeSource,
) -> Result<PreparedMap, Error> {
    let mut engine = Engine::new(source, budget)?;
    base.root.validate(budget.record_limits)?;
    if changes.len() > budget.max_work {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut ordered = BTreeMap::new();
    let mut input_bytes = 0usize;
    for change in changes {
        match change {
            Change::Put(binding) => binding.validate(budget.record_limits)?,
            Change::Remove(coordinate) => coordinate.validate(budget.record_limits)?,
        }
        let key = change.coordinate().key(budget.record_limits)?;
        let bytes = match change {
            Change::Put(binding) => identity::canonical(
                &serde_json::to_value(binding).map_err(|_| Error("INVALID_PUBLICATION_RECORD"))?,
                budget.record_limits,
            )?
            .len(),
            Change::Remove(_) => 0,
        };
        input_bytes = input_bytes
            .checked_add(key.len())
            .and_then(|n| n.checked_add(bytes))
            .filter(|n| *n <= budget.max_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        engine.step(
            key.len()
                .checked_add(bytes)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if ordered.insert(key, change).is_some() {
            return Err(Error("DUPLICATE_PUBLICATION_COORDINATE"));
        }
    }
    let mut node = base.root.node_id.clone();
    for (key, change) in ordered {
        node = engine.update(node, &key, change)?;
    }
    let count = match &node {
        Some(id) => engine.read(id)?.count()?,
        None => 0,
    };
    let root = PublicationRoot {
        format: release::FORMAT.to_owned(),
        node_id: node,
        entry_count: count.to_string(),
    };
    let root_record = root.record(budget.record_limits)?;
    let bytes = engine
        .staged_bytes
        .checked_add(identity::canonical(&root_record, budget.record_limits)?.len())
        .filter(|n| *n <= budget.max_bytes)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let count = engine
        .staged
        .len()
        .checked_add(1)
        .filter(|n| *n <= budget.max_records)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    engine.stats.prepared_bytes = bytes;
    engine.stats.prepared_records = count;
    let mut records = engine
        .staged
        .into_values()
        .map(|staged| staged.record)
        .collect::<Vec<_>>();
    records.push(root_record);
    engine.source.work(0)?;
    Ok(PreparedMap {
        root: VerifiedRoot { root },
        records,
        stats: engine.stats,
    })
}

pub fn lookup(
    root: &VerifiedRoot,
    coordinate: &AssetCoordinate,
    budget: MapBudget,
    source: &mut impl NodeSource,
) -> Result<Option<PublishedBinding>, Error> {
    let key = coordinate.key(budget.record_limits)?;
    let mut engine = Engine::new(source, budget)?;
    let mut current = root.root.node_id.clone();
    if let Some(id) = &current
        && engine.read(id)?.count()?.to_string() != root.root.entry_count
    {
        return Err(Error("PUBLICATION_COUNT_MISMATCH"));
    }
    while let Some(id) = current {
        engine.step(1)?;
        let node = engine.read(&id)?;
        match &node {
            PublicationNode::Leaf { binding } => {
                let found = if binding.coordinate == *coordinate {
                    Some(binding.clone())
                } else {
                    None
                };
                engine.step(0)?;
                return Ok(found);
            }
            PublicationNode::Branch {
                bit,
                prefix_hex,
                zero,
                one,
                ..
            } => {
                engine.children(&node)?;
                if !release::has_prefix(&key, &release::decode_hex(prefix_hex)?, *bit)? {
                    engine.step(0)?;
                    return Ok(None);
                }
                current = Some(if release::bit_at(&key, *bit)? {
                    one.clone()
                } else {
                    zero.clone()
                });
            }
        }
    }
    engine.step(0)?;
    Ok(None)
}

/// Streaming callbacks may observe a valid prefix before a later error. The
/// export is partial until successful completion; never commit acceptance or
/// derived authority from callbacks before the complete operation succeeds.
pub fn export(
    root: &VerifiedRoot,
    budget: MapBudget,
    source: &mut impl NodeSource,
    visit: impl FnMut(&PublishedBinding) -> Result<(), Error>,
) -> Result<MapStats, Error> {
    let mut engine = Engine::new(source, budget)?;
    engine.walk(&root.root, visit)?;
    Ok(engine.stats)
}
