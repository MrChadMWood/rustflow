//! Pure static cohorts from the admitted combined Definition graph. These values
//! are neither workflow intentions nor native discovery/seal/execution authority.
use super::{KeyedExpansions, KeyedExpansionsVersion};
use crate::{Error, identity, profile::OperationalProfile, workflow};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[cfg(test)]
#[path = "generation_plan_cost_diagnostic.rs"]
mod generation_plan_cost_diagnostic;

/// One nonempty, canonically ordered rank. The index counts template ancestry,
/// not invocation execution segments or native owner generations.
#[derive(Debug)]
pub struct GenerationCohort<'a> {
    index: usize,
    templates: Vec<&'a str>,
}

impl<'a> GenerationCohort<'a> {
    pub fn index(&self) -> usize {
        self.index
    }

    pub fn templates(&self) -> &[&'a str] {
        &self.templates
    }
}

/// A complete portable format2 plan borrowing the exact admitted Definition and
/// operational profile. There is no unchecked constructor, alternate-source
/// method, stored mutable cache, command-ID authority or public field mutation.
#[derive(Debug)]
pub struct GenerationPlan<'a> {
    definition: &'a Value,
    definition_bytes: usize,
    profile: &'a OperationalProfile,
    declaration: KeyedExpansions<'a>,
    selected: BTreeSet<&'a str>,
    cohorts: Vec<GenerationCohort<'a>>,
}

impl<'a> GenerationPlan<'a> {
    /// Own this already admitted static dependency. No constructor accepts raw
    /// cohort claims or an alternate Definition/profile. Dynamic receipts are
    /// deliberately not retained in this carrier.
    pub fn into_readiness(
        self,
        owner: std::sync::Arc<Value>,
        profile_owner: std::sync::Arc<OperationalProfile>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<GenerationReadiness, Error> {
        if !std::ptr::eq(self.profile, &*profile_owner) {
            return Err(Error("GENERATION_PROFILE_OWNER_MISMATCH"));
        }
        let member = if std::ptr::eq(self.definition, &*owner) {
            false
        } else if std::ptr::eq(self.definition, &owner["definition"]) {
            true
        } else {
            return Err(Error("GENERATION_DEFINITION_OWNER_MISMATCH"));
        };
        let measurement = identity::canonical_measure(&self.profile.payload, self.profile.limits)?;
        let text_bytes = self
            .profile
            .profile_id
            .len()
            .checked_add(self.profile.selected_store.len())
            .and_then(|n| n.checked_add(self.profile.target_identity.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        // Keep canonical bytes for every reservation; only sizing work changes
        // now that the successful walk no longer sorts or emits punctuation.
        let copy_bytes = measurement
            .bytes()
            .checked_add(text_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let measurement_work = measurement
            .work_units()
            .checked_add(text_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let bytes = self
            .definition_bytes
            .checked_add(copy_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        // Keep the existing conservative reservation for owned path/cohort
        // containers and transient borrowed views. It is NOT a bound on an
        // enclosing owner: that owner may contain unrelated siblings or spare
        // String/Vec capacity not represented by the admitted Definition bytes.
        let mut retained = bytes
            .checked_mul(256)
            .and_then(|n| n.checked_add(std::mem::size_of::<GenerationReadiness>()))
            // The Store retains this carrier behind its own shared Arc too.
            .and_then(|n| n.checked_add(2 * std::mem::size_of::<usize>()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let memory_limit = self.profile.limit("parser_memory_bytes")?;
        if retained > memory_limit {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut remaining = self.profile.limit("parser_work")?;
        let mut charge = |amount| {
            remaining = remaining
                .checked_sub(amount)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            charge(amount)
        };
        charge(measurement_work)?;
        // Charge O(1) capacity inspection at each visited node/entry. No string
        // contents are copied or scanned by this accounting walk. Bound the
        // ENTIRE strong owners whose lifetimes the returned carrier extends,
        // including the Definition member, siblings and the effective profile.
        reserve_retained(
            &mut retained,
            4 * std::mem::size_of::<usize>() + std::mem::size_of::<OperationalProfile>(),
            memory_limit,
        )?;
        retain_value(
            &owner,
            0,
            self.profile.limits.depth,
            memory_limit,
            &mut retained,
            &mut charge,
        )?;
        retain_value(
            &profile_owner.payload,
            0,
            self.profile.limits.depth,
            memory_limit,
            &mut retained,
            &mut charge,
        )?;
        for text in [
            &profile_owner.profile_id,
            &profile_owner.selected_store,
            &profile_owner.target_identity,
        ] {
            charge(1)?;
            reserve_retained(&mut retained, text.capacity(), memory_limit)?;
        }
        for path in &self.selected {
            charge(path.len().checked_add(64).ok_or(Error("RESOURCE_LIMIT"))?)?;
        }
        for cohort in &self.cohorts {
            for path in &cohort.templates {
                charge(path.len().checked_add(64).ok_or(Error("RESOURCE_LIMIT"))?)?;
            }
        }
        Ok(GenerationReadiness {
            definition: owner,
            definition_bytes: self.definition_bytes,
            member,
            profile: profile_owner,
            selected: self
                .selected
                .iter()
                .map(|path| (*path).to_owned())
                .collect(),
            cohorts: self
                .cohorts
                .iter()
                .map(|cohort| {
                    (
                        cohort.index,
                        cohort
                            .templates
                            .iter()
                            .map(|path| (*path).to_owned())
                            .collect(),
                    )
                })
                .collect(),
            retained,
        })
    }
    /// Admit the entire record, identity, supported tasks, all declarations and
    /// combined task/logical-asset graph before considering selection. Selected
    /// paths are exact task members, without duplicates. Missing declared
    /// producers or transitive template ancestors refuse; selection never grows.
    /// One inherited meter and one profile parser-work allowance span admission,
    /// ranking and every closure traversal. Failure returns no partial plan.
    pub fn new_with_meter(
        definition: &'a Value,
        profile: &'a OperationalProfile,
        selected_paths: &[&str],
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::new_with_construction_identity(definition, profile, selected_paths, None, charge)
    }

    /// Reuse only a completed, exact immutable construction-member identity.
    /// Whole-record measurement, schema/graph and every later gate are unchanged.
    /// A missing or mismatched witness uses the ordinary identity gate in place.
    pub fn new_with_construction_identity(
        definition: &'a Value,
        profile: &'a OperationalProfile,
        selected_paths: &[&str],
        identity: Option<&crate::expansion_template::ConstructionDefinitionIdentity>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let mut left = profile.limit("parser_work")?;
        let mut spend = |amount: usize| {
            left = left.checked_sub(amount).ok_or(Error("RESOURCE_LIMIT"))?;
            charge(amount)
        };
        spend(1)?;
        // Full structural validation still precedes graph admission. The direct
        // sizing walk removes sorting/punctuation formatting; debit its linear
        // nodes + entries + decoded text proxy, not retained canonical bytes.
        let measurement = identity::canonical_measure(definition, profile.limits)?;
        let definition_bytes = measurement.bytes();
        spend(measurement.work_units())?;
        // Return the actual graph already constructed by complete common
        // admission. Do not parse a second graph or infer logical edges here.
        let graph = workflow::admit_definition_graph(definition, profile, &mut spend)?;
        if identity.is_some_and(|identity| identity.matches(definition, profile.limits)) {
            spend(crate::expansion_template::ConstructionDefinitionIdentity::HANDOFF_WORK)?;
        } else {
            crate::expansion_template::require_definition_identity(
                definition, profile, &mut spend,
            )?;
        }
        let declaration = KeyedExpansions::parse(
            definition["payload"]
                .get("keyed_expansions")
                .ok_or(Error("INVALID_KEYED_EXPANSIONS"))?,
            profile,
            &mut spend,
        )?;
        if declaration.version() != KeyedExpansionsVersion::GenerationsV2 {
            return Err(Error("GENERATION_PLAN_REQUIRES_VERSION_2"));
        }
        if selected_paths.len() > profile.limit("graph_nodes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut selected = BTreeSet::new();
        for path in selected_paths {
            spend(path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            let (&actual, _) = graph
                .index
                .get_key_value(*path)
                .ok_or(Error("UNKNOWN_TASK_REFERENCE"))?;
            if !selected.insert(actual) {
                return Err(Error("INVALID_WORKFLOW_SCOPE"));
            }
        }
        let mut templates = BTreeMap::new();
        for (ordinal, template) in declaration.templates().iter().enumerate() {
            spend(1)?;
            let node = *graph
                .index
                .get(template.task_path)
                .ok_or(Error("UNKNOWN_TASK_REFERENCE"))?;
            templates.insert(node, ordinal);
        }

        // Propagate the greatest template ancestor rank through every ordinary
        // and logical vertex in the admitted DAG. No template-edges-only graph.
        spend(graph.incoming.len())?;
        let mut counts: Vec<_> = graph.incoming.iter().map(Vec::len).collect();
        let mut ready: VecDeque<_> = counts
            .iter()
            .enumerate()
            .filter_map(|(node, count)| (*count == 0).then_some(node))
            .collect();
        let mut ancestors: Vec<Option<usize>> = vec![None; counts.len()];
        let mut ranks = BTreeMap::new();
        while let Some(node) = ready.pop_front() {
            spend(1)?;
            let contribution = if let Some(&ordinal) = templates.get(&node) {
                let rank = match ancestors[node] {
                    None => 0,
                    Some(rank) => rank.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?,
                };
                ranks.insert(declaration.templates()[ordinal].task_path, rank);
                Some(rank)
            } else {
                ancestors[node]
            };
            for &child in &graph.outgoing[node] {
                spend(1)?;
                ancestors[child] = ancestors[child].max(contribution);
                counts[child] = counts[child]
                    .checked_sub(1)
                    .ok_or(Error("INVALID_GRAPH_STATE"))?;
                if counts[child] == 0 {
                    ready.push_back(child);
                }
            }
        }
        // The graph was cycle-admitted before ranking. Keep this check explicit
        // rather than silently returning a prefix if that invariant changes.
        if ranks.len() != declaration.templates().len() {
            return Err(Error("INVALID_GRAPH_STATE"));
        }

        let mut members: BTreeMap<usize, Vec<&'a str>> = BTreeMap::new();
        for template in declaration.templates() {
            spend(1)?;
            if !selected.contains(template.task_path) {
                continue;
            }
            if !selected.contains(template.producer_path) {
                return Err(Error("INCOMPLETE_EXPANSION_GENERATION_SELECTION"));
            }
            let node = graph.index[template.task_path];
            let mut pending = vec![node];
            let mut seen = BTreeSet::new();
            while let Some(node) = pending.pop() {
                spend(1)?;
                if !seen.insert(node) {
                    continue;
                }
                if let Some(&ancestor) = templates.get(&node)
                    && !selected.contains(declaration.templates()[ancestor].task_path)
                {
                    return Err(Error("INCOMPLETE_EXPANSION_GENERATION_SELECTION"));
                }
                for &parent in &graph.incoming[node] {
                    spend(1)?;
                    pending.push(parent);
                }
            }
            members
                .entry(ranks[template.task_path])
                .or_default()
                .push(template.task_path);
        }
        // Declaration paths were canonically sorted by their checked parser.
        // Filtering that order into rank buckets preserves canonical path order.
        let cohorts = members
            .into_iter()
            .map(|(index, templates)| GenerationCohort { index, templates })
            .collect();
        Ok(Self {
            definition,
            definition_bytes,
            profile,
            declaration,
            selected,
            cohorts,
        })
    }

    pub fn definition(&self) -> &'a Value {
        self.definition
    }

    pub fn profile(&self) -> &'a OperationalProfile {
        self.profile
    }

    pub fn declaration(&self) -> &KeyedExpansions<'a> {
        &self.declaration
    }

    pub fn selected_paths(&self) -> impl ExactSizeIterator<Item = &'a str> + '_ {
        self.selected.iter().copied()
    }

    pub(crate) fn selected_set(&self) -> &BTreeSet<&'a str> {
        &self.selected
    }

    pub fn cohorts(&self) -> &[GenerationCohort<'a>] {
        &self.cohorts
    }
}

fn reserve_retained(bytes: &mut usize, amount: usize, limit: usize) -> Result<(), Error> {
    *bytes = bytes.checked_add(amount).ok_or(Error("RESOURCE_LIMIT"))?;
    if *bytes > limit {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(())
}

/// Conservative resident storage bound, not encoded length or allocator/RSS
/// measurement. Count spare capacities too. Reserve a whole 16-slot BTree node
/// per entry plus a root, above the pinned std node capacity of eleven. Nested
/// Value slots are intentionally overcounted. Refuse before deep recursion or
/// retaining any owner whose accumulated storage exceeds the actual profile.
fn retain_value(
    value: &Value,
    depth: usize,
    depth_limit: usize,
    memory_limit: usize,
    retained: &mut usize,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    charge(1)?;
    if depth > depth_limit {
        return Err(Error("RESOURCE_LIMIT"));
    }
    reserve_retained(retained, std::mem::size_of::<Value>(), memory_limit)?;
    match value {
        Value::String(text) => reserve_retained(retained, text.capacity(), memory_limit)?,
        Value::Array(values) => {
            let slots = values
                .capacity()
                .checked_mul(std::mem::size_of::<Value>())
                .ok_or(Error("RESOURCE_LIMIT"))?;
            reserve_retained(retained, slots, memory_limit)?;
            for value in values {
                retain_value(
                    value,
                    depth.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?,
                    depth_limit,
                    memory_limit,
                    retained,
                    charge,
                )?;
            }
        }
        Value::Object(values) => {
            let nodes = values
                .len()
                .checked_add(1)
                .and_then(|n| n.checked_mul(16 * std::mem::size_of::<(String, Value, usize)>()))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            reserve_retained(retained, nodes, memory_limit)?;
            for (key, value) in values {
                charge(1)?;
                reserve_retained(retained, key.capacity(), memory_limit)?;
                retain_value(
                    value,
                    depth.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?,
                    depth_limit,
                    memory_limit,
                    retained,
                    charge,
                )?;
            }
        }
        _ => (),
    }
    Ok(())
}

/// Owned static plan, not native membership, current readiness or execution
/// authority. Only an admitted GenerationPlan can construct it.
#[derive(Debug)]
pub struct GenerationReadiness {
    definition: std::sync::Arc<Value>,
    definition_bytes: usize,
    member: bool,
    profile: std::sync::Arc<OperationalProfile>,
    selected: Vec<String>,
    cohorts: Vec<(usize, Vec<String>)>,
    retained: usize,
}

impl GenerationReadiness {
    /// O(1) identity check against the exact admitted whole owners and member.
    pub fn matches_static_owners(
        &self,
        owner: &std::sync::Arc<Value>,
        profile_owner: &std::sync::Arc<OperationalProfile>,
        definition: &Value,
    ) -> bool {
        std::sync::Arc::ptr_eq(&self.definition, owner)
            && std::sync::Arc::ptr_eq(&self.profile, profile_owner)
            && std::ptr::eq(self.definition(), definition)
    }

    /// Check exact original strong owners, not merely an equal Definition or a
    /// member pointer in another root. Sharing this immutable owner extends no
    /// new graph, so it needs no second whole-owner capacity walk.
    pub fn matches_static_inputs(
        &self,
        owner: &std::sync::Arc<Value>,
        profile_owner: &std::sync::Arc<OperationalProfile>,
        definition: &Value,
        selected: &[&str],
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<bool, Error> {
        if !self.matches_static_owners(owner, profile_owner, definition)
            || self.selected.len() != selected.len()
        {
            return Ok(false);
        }
        for (actual, expected) in self.selected.iter().zip(selected) {
            charge(
                actual
                    .len()
                    .checked_add(expected.len())
                    .and_then(|n| n.checked_add(1))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if actual != expected {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn static_role_rows(&self) -> Option<&[Value]> {
        let rows = self.definition()["payload"]["keyed_expansions"]["templates"].as_array()?;
        // Raw immutable rows are NOT sorted. A linear lookup is permitted only
        // when r <= 1 + floor(log2(max(r, 1))). Thus its r string comparisons
        // cost at most the parsed lookup's prepaid binary-search bound for
        // every query, independent of selection or string lengths. This O(1)
        // predicate belongs to entry inspection; a miss performs no debit or
        // scan before the existing parsed-plan fallback/error ordering.
        let comparisons = 1 + rows.len().max(1).ilog2() as usize;
        (rows.len() <= comparisons).then_some(rows.as_slice())
    }

    /// Borrow only admitted static role membership, without reconstructing the
    /// declaration, selected set or cohorts. No native producer authority.
    pub fn static_role_cohorts(
        &self,
    ) -> Option<impl ExactSizeIterator<Item = (usize, &[String])> + Clone> {
        self.static_role_rows()?;
        Some(
            self.cohorts
                .iter()
                .map(|(index, paths)| (*index, paths.as_slice())),
        )
    }

    /// Metered lookup in the small admitted raw declaration. Charge the old
    /// comparison upper bound (path bytes + 1 per comparison), plus 128 scalar
    /// units for guard/array/row/field accesses. Admitted schema has at most six
    /// row fields and three producer fields; their fixed-key BTree lookups and
    /// type tests are covered by that extra proxy, including both row checks
    /// when r=2. At most r distinct admitted paths are queried. The eliminated
    /// reborrow alone prepaid 3*sizeof(KeyedExpansion)*r scalar/cell units;
    /// the assertion below ensures that covers this structural term. Selection
    /// comparison also replaces a larger selected-set reconstruction precharge.
    /// This is a conservative work proxy, not whole CPU-event equality. No copied producers
    /// or second index are retained.
    pub fn static_role_producer_with_meter(
        &self,
        path: &str,
        charge: &mut (impl FnMut(usize) -> Result<(), Error> + ?Sized),
    ) -> Result<&str, Error> {
        let rows = self
            .static_role_rows()
            .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?;
        const {
            assert!(128 <= 3 * std::mem::size_of::<super::KeyedExpansion<'_>>());
        }
        let comparisons = 1 + rows.len().max(1).ilog2() as usize;
        charge(
            path.len()
                .checked_add(1)
                .and_then(|n| n.checked_mul(comparisons))
                .and_then(|n| n.checked_add(128))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        for row in rows {
            if row["task_path"].as_str() == Some(path) {
                return row["producer"]["task_path"]
                    .as_str()
                    .ok_or(Error("INVALID_WORKFLOW_SCOPE"));
            }
        }
        Err(Error("INVALID_WORKFLOW_SCOPE"))
    }

    /// Reborrow this exact admitted static plan, without graph/identity admission
    /// or canonical serialization of the Definition. This is not native execution
    /// authority. A borrowed-view memory fit miss is optional: callers may use
    /// ordinary full admission instead. Actual meter/decoder failures propagate.
    pub fn plan_with_meter(
        &self,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Option<GenerationPlan<'_>>, Error> {
        let definition = self.definition();
        let candidate = &definition["payload"]["keyed_expansions"];
        // No allocation precedes this component bound. In particular the
        // declaration parser owns input-name copies, NFC scratch/sets, path and
        // output-name normalization, and growing Vec old/new backing stores.
        // The immutable admitted strings are already canonical, so normalization
        // does not expand their final byte lengths. The factors below also cover
        // intermediate Unicode scratch, minimum allocations and BTree roots/nodes:
        // 256 bytes per source text byte and 32 largest decoder cells per JSON
        // cell, plus separately counted selected/cohort backing. Add the owner's
        // existing reservation rather than treating the whole cap as fresh space.
        // This does NOT bound foreign-owner/SQL composition or process RSS.
        let Some((cells, strings)) = borrowed_declaration_size(candidate, charge)? else {
            return Ok(None);
        };
        let cell = std::mem::size_of::<super::KeyedExpansion<'_>>()
            .max(std::mem::size_of::<String>())
            .max(std::mem::size_of::<GenerationCohort<'_>>());
        let bound = strings.checked_mul(256).and_then(|bytes| {
            cells
                .checked_add(1)?
                .checked_mul(cell)?
                .checked_mul(32)?
                .checked_add(bytes)
        });
        let bound = bound.and_then(|bytes| {
            self.selected
                .len()
                .checked_add(1)?
                .checked_mul(16 * std::mem::size_of::<(&str, usize)>())?
                .checked_add(bytes)
        });
        let mut bound = bound.and_then(|bytes| {
            self.cohorts
                .len()
                .checked_mul(3 * std::mem::size_of::<GenerationCohort<'_>>())?
                .checked_add(bytes)?
                .checked_add(std::mem::size_of::<GenerationPlan<'_>>())
        });
        for (_, paths) in &self.cohorts {
            charge(1)?;
            bound = bound.and_then(|bytes| {
                paths
                    .len()
                    .checked_mul(3 * std::mem::size_of::<&str>())?
                    .checked_add(bytes)
            });
        }
        let memory_limit = self.profile.limit("parser_memory_bytes")?;
        if bound
            .and_then(|bytes| bytes.checked_add(self.retained))
            .is_none_or(|bytes| bytes > memory_limit)
        {
            return Ok(None);
        }
        // The decoder's own meter covers encoding and input-name copying. Also
        // precharge its otherwise unmetered normalization, comparisons, sorting
        // and container construction. A log-size comparison bound times total
        // string bytes covers even common-prefix comparisons (both operands are
        // included). All work consumes the caller's existing allowance.
        charge_declaration_reborrow(candidate, charge)?;
        let declaration = KeyedExpansions::parse(candidate, &self.profile, charge)?;
        let levels = usize::BITS as usize - self.selected.len().max(1).leading_zeros() as usize;
        let mut selected = BTreeSet::new();
        for path in &self.selected {
            // Four linear path passes include an optional caller's exact
            // original-selection comparison (two byte operands); the 16*levels
            // term separately covers tree comparisons/construction. Consumers
            // using that comparison need not add a new pre-metadata debit.
            charge(
                path.len()
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(4 + 16 * levels))
                    .and_then(|n| n.checked_add(16 * std::mem::size_of::<(&str, usize)>()))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            selected.insert(path.as_str());
        }
        charge(
            self.cohorts
                .len()
                .checked_mul(std::mem::size_of::<GenerationCohort<'_>>())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let mut cohorts = Vec::with_capacity(self.cohorts.len());
        for (index, paths) in &self.cohorts {
            charge(
                paths
                    .len()
                    .checked_mul(std::mem::size_of::<&str>() + 1)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            cohorts.push(GenerationCohort {
                index: *index,
                templates: paths.iter().map(String::as_str).collect(),
            });
        }
        Ok(Some(GenerationPlan {
            definition,
            definition_bytes: self.definition_bytes,
            profile: &self.profile,
            declaration,
            selected,
            cohorts,
        }))
    }

    pub fn profile_owner(&self) -> std::sync::Arc<OperationalProfile> {
        std::sync::Arc::clone(&self.profile)
    }
    pub(crate) fn definition(&self) -> &Value {
        if self.member {
            &self.definition["definition"]
        } else {
            &self.definition
        }
    }
    pub fn profile(&self) -> &OperationalProfile {
        &self.profile
    }
    pub fn retained_bytes(&self) -> usize {
        self.retained
    }
    pub fn frontier_with_meter<'a>(
        &'a self,
        completed: impl IntoIterator<Item = (&'a str, &'a Value)>,
        classified: &[(&'a str, workflow::NonExecutionState)],
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<workflow::FrontierSummary, Error> {
        self.frontier_fields_with_meter(completed, classified, charge)
    }

    pub fn frontier_fields_with_meter<'a>(
        &'a self,
        completed: impl IntoIterator<Item = (&'a str, impl Into<crate::json::FieldRead<'a>>)>,
        classified: &[(&'a str, workflow::NonExecutionState)],
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<workflow::FrontierSummary, Error> {
        // Two selected entries alone previously reserved 128 construction units.
        // Reuse that much for the fixed view/iterator/dispatch shell (no heap
        // owner); smaller metadata keeps the real old path, including its errors.
        // No profile getter or new refusal precedes the old precharge checkpoints.
        if self.selected.len() < 2 {
            return self.frontier_with_reconstructed_metadata(completed, classified, charge);
        }
        for (_, paths) in &self.cohorts {
            for path in paths {
                charge(path.len())?;
            }
        }
        for (index, path) in self.selected.iter().enumerate() {
            // Keep the original text reservation: binary search still compares
            // strings. Only removed container/cell construction is discounted.
            // Charge the 128 fixed units as two old 64-unit cells, preserving
            // prefix dominance even on a short/latching external meter.
            charge(
                path.len()
                    .checked_add(if index < 2 { 64 } else { 0 })
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
        }
        workflow::frontier_for_static_generation(
            self.definition(),
            &self.profile,
            &self.selected,
            &self.cohorts,
            completed,
            classified,
            charge,
        )
    }

    // Real allocation reference and small-input fallback, not a synthetic debit.
    // Keeping the old path here lets tests compare fresh dynamic computations.
    fn frontier_with_reconstructed_metadata<'a>(
        &'a self,
        completed: impl IntoIterator<Item = (&'a str, impl Into<crate::json::FieldRead<'a>>)>,
        classified: &[(&'a str, workflow::NonExecutionState)],
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<workflow::FrontierSummary, Error> {
        let selected = self.selected.iter().map(String::as_str).collect();
        let mut cohorts = Vec::new();
        for (index, paths) in &self.cohorts {
            charge(std::mem::size_of::<GenerationCohort<'_>>())?;
            for path in paths {
                charge(
                    path.len()
                        .checked_add(std::mem::size_of::<&str>())
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
            }
            cohorts.push(GenerationCohort {
                index: *index,
                templates: paths.iter().map(String::as_str).collect(),
            });
        }
        for path in &self.selected {
            charge(path.len().checked_add(64).ok_or(Error("RESOURCE_LIMIT"))?)?;
        }
        let definition = if self.member {
            &self.definition["definition"]
        } else {
            &*self.definition
        };
        workflow::frontier_for_reconstructed_generation(
            definition,
            &self.profile,
            &selected,
            &cohorts,
            completed,
            classified,
            charge,
        )
    }
}

// Allocation-free inspection of the admitted declaration only. Length reads are
// O(1), but charge the full text span used by the subsequent conservative bound.
// Overflow is an optional fit miss, never a newly latched RESOURCE_LIMIT.
fn borrowed_declaration_size(
    value: &Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Option<(usize, usize)>, Error> {
    charge(1)?;
    let mut cells = 1_usize;
    let mut strings = 0_usize;
    match value {
        Value::String(text) => {
            charge(text.len())?;
            strings = text.len();
        }
        Value::Array(values) => {
            for value in values {
                let Some((nested_cells, nested_strings)) =
                    borrowed_declaration_size(value, charge)?
                else {
                    return Ok(None);
                };
                let Some(total_cells) = cells.checked_add(nested_cells) else {
                    return Ok(None);
                };
                let Some(total_strings) = strings.checked_add(nested_strings) else {
                    return Ok(None);
                };
                cells = total_cells;
                strings = total_strings;
            }
        }
        Value::Object(values) => {
            for (key, value) in values {
                charge(key.len())?;
                let Some((nested_cells, nested_strings)) =
                    borrowed_declaration_size(value, charge)?
                else {
                    return Ok(None);
                };
                let Some(total_cells) = cells
                    .checked_add(nested_cells)
                    .and_then(|n| n.checked_add(1))
                else {
                    return Ok(None);
                };
                let Some(total_strings) = strings
                    .checked_add(nested_strings)
                    .and_then(|n| n.checked_add(key.len()))
                else {
                    return Ok(None);
                };
                cells = total_cells;
                strings = total_strings;
            }
        }
        _ => (),
    }
    Ok(Some((cells, strings)))
}

fn charge_declaration_reborrow(
    candidate: &Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    let rows = candidate["templates"]
        .as_array()
        .ok_or(Error("INVALID_KEYED_EXPANSIONS"))?;
    let levels = usize::BITS as usize - rows.len().max(1).leading_zeros() as usize;
    charge(
        rows.len()
            .checked_mul(3 * std::mem::size_of::<super::KeyedExpansion<'_>>())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    for row in rows {
        // Path normalization owns segment strings, NFC sets and a joined path;
        // template paths additionally participate in the uniqueness tree/sort.
        for (value, factor) in [
            (&row["task_path"], 16 + 16 * levels),
            (&row["producer"]["task_path"], 16),
            (&row["producer"]["output_name"], 16),
        ] {
            let text = value.as_str().ok_or(Error("INVALID_KEYED_EXPANSIONS"))?;
            let text_levels = usize::BITS as usize - text.len().max(1).leading_zeros() as usize;
            charge(
                text.len()
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(factor + 16 * text_levels))
                    .and_then(|n| n.checked_add(64))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
        }
        let names = row["input_names"]
            .as_array()
            .ok_or(Error("INVALID_KEYED_EXPANSIONS"))?;
        let levels = usize::BITS as usize - names.len().max(1).leading_zeros() as usize;
        charge(
            names
                .len()
                .checked_mul(16 * std::mem::size_of::<(String, usize)>())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        for name in names {
            let text = name.as_str().ok_or(Error("INVALID_KEYED_EXPANSIONS"))?;
            let text_levels = usize::BITS as usize - text.len().max(1).leading_zeros() as usize;
            charge(
                text.len()
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(16 + 16 * (levels + text_levels)))
                    .and_then(|n| n.checked_add(64))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
        }
    }
    Ok(())
}
