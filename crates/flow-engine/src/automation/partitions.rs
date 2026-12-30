//! A schedule's `partitions:` rule (R32-M4-01 section 6.1, PT-08 part a):
//! a tick is an instant and a partition a data interval, joined only by
//! this rule. Each due tick maps to the selection its run carries in
//! `context.partitions`; the request key stays the tick instant.
//!
//! | Rule | Selects, for the partition `P` containing the tick |
//! | --- | --- |
//! | `previous` | the partition before `P`: the last one whose window ended at or before the tick |
//! | `current` | `P` itself, open until it ends: refused at plan unless each asset it selects has `include-open` |
//! | `{last: N}` | the `N` partitions before `P`, as one range |
//! | `{offset: -K}` | the partition `K` before `P` (`0` is `current`) |
//! | `all` | every member of a static or dynamic domain at the run's pin |
//!
//! The bare form names no domain: it applies to the one domain the flow's
//! partitioned assets are bound to. `{DOMAIN: RULE, ...}` names each
//! domain, for a flow with several. Time rules need a time domain; `all`
//! needs a static or dynamic one.
//!
//! A multi domain is selected through its dimensions: the rules of every
//! dimension domain together select their product
//! (`{months: previous, sources: all}`), which the run enumerates as keys.
//! The bare form, or a rule naming only some of a needed multi domain's
//! dimensions, is refused at plan with [`SCHEDULE_PARTITION_INVALID`],
//! naming the dimensions missing.
//!
//! The rule is read against the flow's current plan and each domain's
//! current revision when the schedule is evaluated (the run itself pins
//! the revision it is submitted at). A flow whose plan needs a selection
//! and a schedule with no rule is refused at plan,
//! [`SCHEDULE_PARTITION_REQUIRED`].

use crate::partition::DomainSpec;
use crate::plan::PlanSpec;
use crate::*;
use flow_core::slices::{self, Domain, Selection, Selections, TimeDomain};
use flow_store_api::partitions::DomainState;
use serde_json::Value as Json;
use std::collections::{BTreeMap, BTreeSet};

/// A schedule of a flow whose partitioned assets need a selection, without
/// `partitions:`; or a rule that names no domain the flow can select.
pub const SCHEDULE_PARTITION_REQUIRED: &str = "SCHEDULE_PARTITION_REQUIRED";
/// A malformed `partitions:` rule, or one of the wrong kind for its
/// domain.
pub const SCHEDULE_PARTITION_INVALID: &str = "SCHEDULE_PARTITION_INVALID";

/// The most partitions `{last: N}` selects, and the furthest
/// `{offset: -K}` reaches back.
pub const MAX_RULE_SPAN: i64 = 1000;

/// One domain's rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rule {
    /// `{offset: K}`, `K <= 0`: `previous` is `-1`, `current` is `0`.
    Offset(i64),
    /// `{last: N}`, `N >= 1`.
    Last(i64),
    /// `all`.
    All,
}

impl Rule {
    fn parse(value: &Json) -> Option<Self> {
        match value {
            Json::String(word) => match word.as_str() {
                "previous" => Some(Self::Offset(-1)),
                "current" => Some(Self::Offset(0)),
                "all" => Some(Self::All),
                _ => None,
            },
            Json::Object(fields) if fields.len() == 1 => {
                let (name, n) = fields.iter().next().expect("one field");
                let n = n.as_i64()?;
                match name.as_str() {
                    "last" if (1..=MAX_RULE_SPAN).contains(&n) => Some(Self::Last(n)),
                    "offset" if (-MAX_RULE_SPAN..=0).contains(&n) => Some(Self::Offset(n)),
                    _ => None,
                }
            }
            _ => None,
        }
    }

    fn timed(self) -> bool {
        self != Self::All
    }
}

/// The stored rule: bare, or by domain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Spec {
    Bare(Rule),
    ByDomain(BTreeMap<String, Rule>),
}

const FORM: &str = "partitions is previous, current, all, {last: N} (1 to 1000), {offset: -K} \
                    (0 to -1000), or {DOMAIN: one of those, ...}";

impl Spec {
    /// Parse the stored `partitions` value.
    pub fn parse(value: &Json) -> std::result::Result<Self, String> {
        if let Some(rule) = Rule::parse(value) {
            return Ok(Self::Bare(rule));
        }
        let fields = value
            .as_object()
            .filter(|fields| !fields.is_empty())
            .ok_or(FORM)?;
        let mut out = BTreeMap::new();
        for (domain, rule) in fields {
            if !crate::partition::valid_domain_name(domain)
                || domain == "last"
                || domain == "offset"
            {
                return Err(FORM.to_owned());
            }
            out.insert(domain.clone(), Rule::parse(rule).ok_or(FORM)?);
        }
        Ok(Self::ByDomain(out))
    }
}

/// The domains a plan's runs must select, each with the partitioned
/// assets that make it so: an asset a task materializes through a port
/// that is not `reported`, or reads through an input port. Ascending,
/// without repeats.
pub(crate) fn selecting_assets(plan: &PlanSpec) -> BTreeMap<String, BTreeSet<String>> {
    let facet = &plan.partitions;
    let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (task, assets) in &plan.assets {
        for asset in assets.outputs.keys() {
            let Some(binding) = facet.assets.get(asset) else {
                continue;
            };
            let reported = facet
                .ports
                .get(task)
                .and_then(|ports| ports.outputs.get(asset))
                .is_some_and(|port| port.reported);
            if !reported {
                out.entry(binding.domain.clone())
                    .or_default()
                    .insert(asset.clone());
            }
        }
    }
    for ports in facet.ports.values() {
        for input in &ports.inputs {
            if let Some(binding) = facet.assets.get(&input.asset) {
                out.entry(binding.domain.clone())
                    .or_default()
                    .insert(input.asset.clone());
            }
        }
    }
    out
}

/// The dimension domains of `domain` when it is a multi domain binding an
/// output a run must select, which a run selects through them
/// ([`crate::partition::compose`]).
fn composed_dimensions(plan: &PlanSpec, domain: &str) -> Option<Vec<String>> {
    match plan.partitions.domains.get(domain) {
        Some(DomainSpec::Multi { dimensions })
            if !super::slices::outputs(plan, domain).is_empty() =>
        {
            Some(dimensions.iter().map(|d| d.domain.clone()).collect())
        }
        _ => None,
    }
}

fn kind_fits(rule: Rule, spec: &DomainSpec) -> bool {
    match spec {
        DomainSpec::Time(_) => rule.timed(),
        DomainSpec::Static { .. } | DomainSpec::Dynamic { .. } => !rule.timed(),
        DomainSpec::Multi { .. } => false,
    }
}

/// The rule for each domain, checked against `plan`: `None` (no rule) is
/// refused when the plan needs a selection, and a bare rule needs exactly
/// one domain to select. `Err((code, message))`.
pub fn resolve(
    spec: Option<&Spec>,
    plan: &PlanSpec,
) -> std::result::Result<BTreeMap<String, Rule>, (&'static str, String)> {
    let selecting = selecting_assets(plan);
    let needed: Vec<String> = selecting.keys().cloned().collect();
    let domains = &plan.partitions.domains;
    let resolved = match spec {
        None if needed.is_empty() => return Ok(BTreeMap::new()),
        None => {
            return Err((
                SCHEDULE_PARTITION_REQUIRED,
                format!(
                    "the flow's partitioned assets need a selection of {}; give the schedule \
                     partitions: (previous, current, {{last: N}}, {{offset: -K}} or all)",
                    needed.join(", ")
                ),
            ));
        }
        Some(Spec::Bare(rule)) => match needed.as_slice() {
            [domain] => match composed_dimensions(plan, domain) {
                Some(dimensions) => {
                    return Err((
                        SCHEDULE_PARTITION_INVALID,
                        format!(
                            "the flow's assets use multi domain {domain}; name a rule for each \
                             of its dimension domains, as partitions: {{{}}}",
                            dimensions
                                .iter()
                                .map(|d| format!("{d}: RULE"))
                                .collect::<Vec<_>>()
                                .join(", ")
                        ),
                    ));
                }
                None => BTreeMap::from([(domain.clone(), *rule)]),
            },
            [] => {
                return Err((
                    SCHEDULE_PARTITION_INVALID,
                    "partitions is set but the flow has no partitioned assets".to_owned(),
                ));
            }
            several => {
                return Err((
                    SCHEDULE_PARTITION_REQUIRED,
                    format!(
                        "the flow's assets use domains {}; name each, as partitions: {{DOMAIN: \
                         RULE}}",
                        several.join(", ")
                    ),
                ));
            }
        },
        Some(Spec::ByDomain(rules)) => rules.clone(),
    };
    // A multi output is selected through a rule for each of its dimension
    // domains (the run composes their product); naming only some of them
    // would leave every tick's run without a selection of it.
    for domain in &needed {
        let Some(dimensions) = composed_dimensions(plan, domain) else {
            continue;
        };
        if resolved.contains_key(domain) {
            continue;
        }
        let missing: Vec<&str> = dimensions
            .iter()
            .map(String::as_str)
            .filter(|d| !resolved.contains_key(*d))
            .collect();
        if !missing.is_empty() {
            return Err((
                SCHEDULE_PARTITION_INVALID,
                format!(
                    "partitions selects multi domain {domain} through its dimension domains \
                     {}; name a rule for {} too",
                    dimensions.join(", "),
                    missing.join(", ")
                ),
            ));
        }
    }
    for (domain, rule) in &resolved {
        let Some(spec) = domains.get(domain) else {
            return Err((
                SCHEDULE_PARTITION_INVALID,
                format!("partitions names {domain}, which the flow does not use"),
            ));
        };
        if !kind_fits(*rule, spec) {
            return Err((
                SCHEDULE_PARTITION_INVALID,
                format!(
                    "partitions of {domain}: {} is {}; previous, current, last and offset are \
                     for time domains, all for static and dynamic ones",
                    domain,
                    spec.describe()
                ),
            ));
        }
        // `current` selects the window still open at the tick: a member
        // only of an asset that includes open windows.
        if *rule == Rule::Offset(0) {
            // A dimension's rule selects for the multi domains it composes.
            let composing = selecting.iter().filter(|(multi, _)| {
                composed_dimensions(plan, multi).is_some_and(|dims| dims.contains(domain))
            });
            let closed: Vec<&str> = selecting
                .get(domain)
                .into_iter()
                .chain(composing.map(|(_, assets)| assets))
                .flatten()
                .filter(|asset| {
                    plan.partitions
                        .assets
                        .get(*asset)
                        .is_some_and(|binding| !binding.extent.include_open)
                })
                .map(String::as_str)
                .collect();
            if !closed.is_empty() {
                return Err((
                    SCHEDULE_PARTITION_INVALID,
                    format!(
                        "partitions of {domain}: current selects the window still open at each \
                         tick, which is no partition of {} without open windows; give it \
                         include-open, or use previous",
                        closed.join(", ")
                    ),
                ));
            }
        }
    }
    Ok(resolved)
}

/// A schedule's resolved rules with each domain's key space at its
/// current revision, ready to map ticks.
#[derive(Debug, Clone)]
pub struct Mapper {
    rules: Vec<(String, Rule, Option<TimeDomain>)>,
}

impl Mapper {
    /// Read the flow's plan at `revision` and each domain the rule selects
    /// at its current revision. `Ok(None)`: the schedule selects nothing.
    /// `Err(why)`: the schedule cannot be evaluated.
    pub(crate) fn read<T: Tx>(
        tx: &mut T,
        spec: Option<&Spec>,
        revision: &str,
    ) -> Result<std::result::Result<Option<Self>, String>> {
        let Some(document) = tx.load_plan(revision)? else {
            return Err(StoreError::Corrupt(format!("plan {revision}")).into());
        };
        let plan = PlanSpec::parse(&document)
            .ok_or_else(|| StoreError::Corrupt(format!("plan {revision}")))?;
        let resolved = match resolve(spec, &plan) {
            Ok(resolved) if resolved.is_empty() => return Ok(Ok(None)),
            Ok(resolved) => resolved,
            Err((code, why)) => return Ok(Err(format!("{code}: {why}"))),
        };
        let mut rules = Vec::new();
        for (domain, rule) in resolved {
            let Some(row) = tx.load_partition_domain(&domain)? else {
                return Ok(Err(format!("partition domain {domain} is not registered")));
            };
            if row.state == DomainState::Retired {
                return Ok(Err(format!("partition domain {domain} is retired")));
            }
            // The newest definition at or before the current revision.
            let Some(stored) = tx.load_partition_domain_revision(&domain, row.revision)? else {
                return Err(StoreError::Corrupt(format!(
                    "partition domain {domain} has no definition at revision {}",
                    row.revision
                ))
                .into());
            };
            rules.push(Self::entry(&domain, rule, &stored.document)?);
        }
        Ok(Ok(Some(Self { rules })))
    }

    fn entry(
        domain: &str,
        rule: Rule,
        document: &str,
    ) -> Result<(String, Rule, Option<TimeDomain>)> {
        let parsed = crate::partition_domains::parse_definition(document)
            .map_err(|why| StoreError::Corrupt(format!("partition domain {domain}: {why}")))?;
        let time = match parsed {
            Domain::Time(time) => Some(time),
            _ => None,
        };
        Ok((domain.to_owned(), rule, time))
    }

    /// The selection of the tick at UTC second `at_s`.
    pub fn select(&self, at_s: i64) -> std::result::Result<Selections, slices::Error> {
        let mut out = Selections::new();
        for (domain, rule, time) in &self.rules {
            let selection = match (rule, time) {
                (Rule::All, _) => Selection::All,
                (Rule::Offset(by), Some(time)) => {
                    let (key, _) = time.containing(at_s)?;
                    Selection::keys([time.shift(&key, *by)?.0])
                }
                (Rule::Last(n), Some(time)) => {
                    let (key, _) = time.containing(at_s)?;
                    let first = time.shift(&key, -n)?.0;
                    let last = time.shift(&key, -1)?.0;
                    if *n == 1 {
                        Selection::keys([last])
                    } else {
                        Selection::range(&first, &last)
                    }
                }
                (_, None) => {
                    return Err(slices::Diagnostic::new(
                        slices::Code::SelectionInvalid,
                        format!("{domain} is not a time domain"),
                    )
                    .into());
                }
            };
            out = out.with(domain, selection);
        }
        Ok(out)
    }
}
