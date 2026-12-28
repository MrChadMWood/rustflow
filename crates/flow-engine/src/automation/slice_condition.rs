//! What a trigger condition over partition slices reads (AU-06 part b,
//! R32-M4-01 section 6.2): the candidate slices and, per candidate, each
//! subject's slice status and the mapped upstream slices of its `deps`.
//!
//! - A trigger without a run predicate whose asset or `deps` subjects are
//!   bound to a partition domain is evaluated per candidate slice. Its
//!   bound subjects are bound to one domain, the trigger's; the candidates
//!   are that domain's members named by the condition's `partitions:`
//!   scope ([`Scope`]: `latest` by default for a time domain, required for
//!   another), at most `max-candidates` of them.
//! - Each slice's status is PT-07's ([`crate::partition::status::read`]):
//!   missing, empty, current, stale, in progress or unknown, from rows
//!   alone. There is no second staleness computation.
//! - `{deps: K, ...}` maps the candidate slice of `K` through the input
//!   ports of the task of the trigger's flow that materializes `K`, as a
//!   run of that flow selecting the candidate would pin them
//!   ([`crate::partition::task_slices`]), and reads each upstream slice's
//!   status (a whole upstream asset's newest record).
//! - Statuses are read in a read transaction of their own before the
//!   evaluation transaction, as a status read is (it takes no lock), so
//!   no automation transaction locks an invocation, a run or a scope. The
//!   evaluation transaction checks the automation row did not move since,
//!   reads its open requests (in-flight suppression) and the request keys
//!   (idempotence), and admits.

use super::condition::{Definition, definition};
use crate::evidence::{AssetEvidence, Checks, Expr, Scope, SliceEvidence};
use crate::partition::status::{self, Span, Status, StatusQuery};
use crate::partition::{self as partition, DomainSpec, Pins, StoreMembership, task_slices};
use crate::plan::PlanSpec;
use crate::*;
use flow_core::slices::{Selection, Selections, SliceState};
use std::collections::{BTreeMap, BTreeSet};

/// The default and largest `max-candidates`.
pub const DEFAULT_MAX_CANDIDATES: u32 = 256;

/// The upstream slices of one candidate, or why they cannot be read.
pub type Upstream = crate::evidence::Inputs;

/// What one read of a slice condition found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SliceCut {
    /// The read's database time.
    pub at_ms: i64,
    pub domain: String,
    /// The domain revision the slices were read at.
    pub revision: i64,
    pub scope: Scope,
    /// Candidate keys, in domain order.
    pub candidates: Vec<String>,
    /// The scope has more members than `max-candidates`.
    pub truncated: bool,
    /// Per bound asset subject, per candidate key, its slice.
    pub slices: BTreeMap<String, BTreeMap<String, SliceEvidence>>,
    /// Per `deps` subject, per candidate key, its upstream slices.
    pub deps: BTreeMap<String, BTreeMap<String, Upstream>>,
}

/// The read before an evaluation: the automation row it read and what it
/// found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Prefetch {
    /// Nothing is bound to a domain: the whole-asset evaluation.
    Whole,
    /// Evaluate per candidate slice.
    Slices(SliceCut),
    /// The condition cannot be evaluated over slices now (the reason).
    Failed(String),
}

fn failed(why: impl Into<String>) -> Result<Prefetch> {
    Ok(Prefetch::Failed(why.into()))
}

fn span(scope: &Scope) -> Span {
    match scope {
        Scope::Latest => Span::Last(1),
        Scope::Last(n) => Span::Last(*n),
        Scope::Range(first, last) => Span::Range {
            first: first.clone(),
            last: last.clone(),
        },
        Scope::Keys(keys) => Span::Keys(keys.clone()),
        Scope::All => Span::All,
    }
}

/// A refusal of a status read, as the reason a slice read failed.
fn refused(error: Error) -> Result<String> {
    match error {
        Error::Invalid(found) => Ok(found
            .first()
            .map(|why| format!("{}: {}", why.code, why.message))
            .unwrap_or_else(|| "the slices cannot be read".into())),
        other => Err(other),
    }
}

/// One status read, its slices as evidence by key; `Err` with a refusal's
/// reason.
fn statuses<T: Tx + ?Sized>(
    tx: &mut T,
    asset: &str,
    span: Span,
    limit: u32,
    now_ms: i64,
    port_slices: usize,
) -> Result<std::result::Result<(Vec<SliceEvidence>, bool), String>> {
    let query = StatusQuery {
        asset,
        span,
        only: None,
        after: None,
        limit,
    };
    match status::read(tx, &query, port_slices, now_ms) {
        Ok(read) => Ok(Ok((
            read.slices.into_iter().map(evidence).collect(),
            read.next_after.is_some(),
        ))),
        Err(error) => refused(error).map(Err),
    }
}

fn evidence(slice: status::SliceStatus) -> SliceEvidence {
    SliceEvidence {
        key: slice.key,
        standing: slice.standing,
        reason: slice.reason,
        in_progress: slice.status == Status::InProgress,
        version: slice
            .record
            .as_ref()
            .map(|record| (record.accepted_at_ms, record.commit.clone())),
        run: slice.record.as_ref().map(|record| record.run.clone()),
        checks: None,
        changed: slice
            .changed
            .into_iter()
            .map(|change| (format!("{}@{}", change.asset, change.key), change.current))
            .collect(),
    }
}

/// The statuses of `keys` of `asset`, read in pages of at most
/// [`MAX_DISCOVERY_PAGE`] keys.
fn slices_of<T: Tx + ?Sized>(
    tx: &mut T,
    asset: &str,
    keys: &BTreeSet<String>,
    now_ms: i64,
    port_slices: usize,
) -> Result<std::result::Result<BTreeMap<String, SliceEvidence>, String>> {
    let keys: Vec<String> = keys.iter().cloned().collect();
    let mut out = BTreeMap::new();
    for chunk in keys.chunks(MAX_DISCOVERY_PAGE as usize) {
        let read = statuses(
            tx,
            asset,
            Span::Keys(chunk.to_vec()),
            chunk.len() as u32,
            now_ms,
            port_slices,
        )?;
        match read {
            Ok((found, _)) => out.extend(found.into_iter().map(|slice| (slice.key.clone(), slice))),
            Err(why) => return Ok(Err(why)),
        }
    }
    Ok(Ok(out))
}

/// Read the checks of each valued slice's record, by commit.
fn read_checks<T: Tx + ?Sized>(
    tx: &mut T,
    asset: &str,
    slices: &mut BTreeMap<String, SliceEvidence>,
) -> Result<()> {
    let mut by_commit: BTreeMap<String, Vec<CheckResultRow>> = BTreeMap::new();
    for slice in slices.values_mut() {
        let (Some((_, commit)), Status::Current | Status::Stale) = (&slice.version, slice.standing)
        else {
            continue;
        };
        if !by_commit.contains_key(commit) {
            let (_, rows) = tx.load_asset_records(commit)?;
            by_commit.insert(commit.clone(), rows);
        }
        slice.checks = Some(Checks::of(asset, Some(&slice.key), &by_commit[commit]));
    }
    Ok(())
}

/// The whole-asset evidence of `asset`'s newest record.
fn whole<T: Tx + ?Sized>(tx: &mut T, asset: &str, checked: bool) -> Result<AssetEvidence> {
    Ok(match tx.load_latest_materialization(asset)? {
        None => AssetEvidence::Missing,
        Some(row) if row.partition.is_some() => AssetEvidence::Partitioned,
        Some(row) if row.coverage == flow_store_api::partitions::Coverage::Empty => {
            AssetEvidence::Empty {
                version: (row.accepted_at_ms, row.commit),
                run: row.run,
            }
        }
        Some(row) => {
            let checks = if checked {
                let (_, rows) = tx.load_asset_records(&row.commit)?;
                Some(Checks::of(asset, None, &rows))
            } else {
                None
            };
            AssetEvidence::Materialized {
                version: (row.accepted_at_ms, row.commit),
                run: row.run,
                checks,
            }
        }
    })
}

/// Per candidate, its input slices `(asset, key)`.
type InputKeys = BTreeMap<String, Vec<(String, String)>>;

/// Per candidate, the input slices (`(asset, key)`, key `""` for a whole
/// asset) of the task of `plan` that materializes `subject`, as a run of
/// that plan selecting the candidate in `domain` pins them; `Err` with the
/// reason for every candidate when they cannot be mapped.
fn upstream_keys<T: Tx + ?Sized>(
    tx: &mut T,
    plan: &PlanSpec,
    subject: &str,
    domain: &str,
    candidates: &[String],
    now_ms: i64,
    port_slices: usize,
) -> Result<std::result::Result<InputKeys, &'static str>> {
    let Some(task) = plan
        .tasks
        .iter()
        .map(|task| task.task.as_str())
        .find(|task| {
            plan.assets
                .get(*task)
                .is_some_and(|assets| assets.outputs.contains_key(subject))
        })
    else {
        return Ok(Err("no_producer"));
    };
    let Some(document) = partition::task_document(plan, task) else {
        return Ok(Err("no_producer"));
    };
    let mut revisions = BTreeMap::new();
    let mut documents = BTreeMap::new();
    for binding in document.bindings.values() {
        if revisions.contains_key(&binding.domain) {
            continue;
        }
        let Some(row) = tx.load_partition_domain(&binding.domain)? else {
            return Ok(Err("domain_unknown"));
        };
        let (more, docs) = status::current_domains(&mut *tx, &row)?;
        revisions.extend(more);
        documents.extend(docs);
    }
    let Ok(mut pins) = Pins::new(revisions, documents, Selections::new(), now_ms) else {
        return Ok(Err("mapping_unresolved"));
    };
    let outputs = partition::outputs(plan, task);
    let revisions = pins.revisions.clone();
    let membership = StoreMembership::new(&mut *tx, &revisions);
    let mut out = BTreeMap::new();
    let mut broken = false;
    for candidate in candidates {
        pins.selections = Selections::new().with(domain, Selection::keys([candidate.as_str()]));
        match task_slices(&outputs, &document, &pins, &membership, port_slices) {
            Ok(slices) => {
                let mut read = Vec::new();
                for port in slices.inputs.values() {
                    for slice in &port.slices {
                        if slice.state != SliceState::OutOfRange {
                            read.push((port.asset.clone(), slice.key.clone()));
                        }
                    }
                }
                read.sort();
                read.dedup();
                out.insert(candidate.clone(), read);
            }
            Err(_) => {
                broken = true;
                break;
            }
        }
    }
    if let Some(error) = membership.finish() {
        return Err(error.into());
    }
    Ok(if broken {
        Err("mapping_unresolved")
    } else {
        Ok(out)
    })
}

/// The `deps` evidence of `subject` for every candidate.
#[allow(clippy::too_many_arguments)]
fn read_deps<T: Tx + ?Sized>(
    tx: &mut T,
    plan: Option<&PlanSpec>,
    subject: &str,
    domain: &str,
    candidates: &[String],
    checked: bool,
    now_ms: i64,
    port_slices: usize,
) -> Result<BTreeMap<String, Upstream>> {
    let every = |reason: &'static str| {
        candidates
            .iter()
            .map(|key| (key.clone(), Err(reason)))
            .collect()
    };
    let Some(plan) = plan else {
        return Ok(every("no_plan"));
    };
    let mapped = match upstream_keys(tx, plan, subject, domain, candidates, now_ms, port_slices)? {
        Ok(mapped) => mapped,
        Err(reason) => return Ok(every(reason)),
    };
    let mut wanted: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for inputs in mapped.values() {
        for (asset, key) in inputs {
            wanted.entry(asset.clone()).or_default().insert(key.clone());
        }
    }
    // Each upstream asset once: its slices' statuses, or its whole record.
    let mut read: BTreeMap<String, std::result::Result<BTreeMap<String, AssetEvidence>, &str>> =
        BTreeMap::new();
    for (asset, keys) in wanted {
        let found = if keys.contains("") {
            Ok(BTreeMap::from([(
                String::new(),
                whole(tx, &asset, checked)?,
            )]))
        } else {
            match slices_of(tx, &asset, &keys, now_ms, port_slices)? {
                Ok(mut slices) => {
                    if checked {
                        read_checks(tx, &asset, &mut slices)?;
                    }
                    Ok(slices
                        .into_iter()
                        .map(|(key, slice)| (key, AssetEvidence::Slice(slice)))
                        .collect())
                }
                Err(_) => Err("input_unreadable"),
            }
        };
        read.insert(asset, found);
    }
    let mut out = BTreeMap::new();
    for (candidate, inputs) in mapped {
        let mut upstream = Vec::new();
        let mut failure = None;
        for (asset, key) in inputs {
            match read.get(&asset) {
                Some(Ok(found)) => {
                    let label = if key.is_empty() {
                        asset.clone()
                    } else {
                        format!("{asset}@{key}")
                    };
                    let evidence = found.get(&key).cloned().unwrap_or(AssetEvidence::Missing);
                    upstream.push((label, evidence));
                }
                Some(Err(reason)) => failure = Some(*reason),
                None => failure = Some("input_unreadable"),
            }
        }
        out.insert(
            candidate,
            match failure {
                Some(reason) => Err(reason),
                None => Ok(upstream),
            },
        );
    }
    Ok(out)
}

/// The read of trigger `row` before its evaluation, at database time
/// `now_ms` in a read transaction, with `port_slices` slices on any port.
pub(crate) fn read<T: Tx + ?Sized>(
    tx: &mut T,
    row: &AutomationRow,
    now_ms: i64,
    port_slices: usize,
) -> Result<Prefetch> {
    let Ok(Definition {
        when,
        max_candidates,
        ..
    }) = definition(&row.document)
    else {
        return Ok(Prefetch::Whole);
    };
    if when.run().is_some() {
        return Ok(Prefetch::Whole);
    }
    let expr: &Expr = &when;
    let assets = expr.assets();
    let deps = expr.deps();
    let mut bound: BTreeMap<String, String> = BTreeMap::new();
    for subject in assets.iter().chain(&deps) {
        if let Some(binding) = tx.load_asset_partition(subject)? {
            bound.insert(subject.clone(), binding.domain);
        }
    }
    let domains: BTreeSet<&str> = bound.values().map(String::as_str).collect();
    let domain = match domains.into_iter().collect::<Vec<_>>().as_slice() {
        [] if deps.is_empty() && expr.scope().is_none() => return Ok(Prefetch::Whole),
        [] => {
            return failed(
                "the condition names partitions or deps, but no subject is bound to a \
                 partition domain",
            );
        }
        [one] => (*one).to_owned(),
        several => {
            return failed(format!(
                "the condition's subjects are bound to the domains {}; a trigger evaluates \
                 the slices of one domain",
                several.join(", ")
            ));
        }
    };
    if let Some(unbound) = deps.iter().find(|subject| !bound.contains_key(*subject)) {
        return failed(format!(
            "deps {unbound}: the asset is bound to no partition domain"
        ));
    }
    let Some(domain_row) = tx.load_partition_domain(&domain)? else {
        return failed(format!("partition domain {domain} is not registered"));
    };
    let scope = match expr.scope() {
        Some(scope) => scope.clone(),
        None => {
            let definition = tx.load_partition_domain_revision(&domain, domain_row.revision)?;
            match definition.and_then(|row| DomainSpec::of_document(&row.document)) {
                Some(DomainSpec::Time(_)) => Scope::Latest,
                Some(spec) => {
                    return failed(format!(
                        "{domain} is {}: name the slices to evaluate, partitions: all, {{keys: \
                         [...]}} or {{range: [FIRST, LAST]}}",
                        spec.describe()
                    ));
                }
                None => {
                    return Err(StoreError::Corrupt(format!(
                        "partition domain {domain} has no definition at revision {}",
                        domain_row.revision
                    ))
                    .into());
                }
            }
        }
    };
    let limit = match scope {
        Scope::Last(n) => n,
        _ => max_candidates,
    };
    // The candidates: the first bound subject's slices of the scope.
    let first = bound.keys().next().expect("one bound subject").clone();
    let (found, truncated) = match statuses(tx, &first, span(&scope), limit, now_ms, port_slices)? {
        Ok(found) => found,
        Err(why) => return failed(why),
    };
    let candidates: Vec<String> = found.iter().map(|slice| slice.key.clone()).collect();
    let checked = expr.reads_checks();
    let mut slices = BTreeMap::new();
    let mut first_slices: BTreeMap<String, SliceEvidence> = found
        .into_iter()
        .map(|slice| (slice.key.clone(), slice))
        .collect();
    if checked {
        read_checks(tx, &first, &mut first_slices)?;
    }
    let keys: BTreeSet<String> = candidates.iter().cloned().collect();
    for asset in &assets {
        if !bound.contains_key(asset) {
            continue;
        }
        if *asset == first {
            slices.insert(asset.clone(), first_slices.clone());
            continue;
        }
        let mut read = if keys.is_empty() {
            BTreeMap::new()
        } else {
            match slices_of(tx, asset, &keys, now_ms, port_slices)? {
                Ok(read) => read,
                Err(why) => return failed(why),
            }
        };
        if checked {
            read_checks(tx, asset, &mut read)?;
        }
        slices.insert(asset.clone(), read);
    }
    let mut upstream = BTreeMap::new();
    if !deps.is_empty() {
        let plan = match row.flow.as_deref() {
            Some(flow) => match tx.load_flow(flow)? {
                Some(flow) => tx
                    .load_plan(&flow.revision)?
                    .and_then(|document| PlanSpec::parse(&document)),
                None => None,
            },
            None => None,
        };
        for subject in &deps {
            upstream.insert(
                subject.clone(),
                read_deps(
                    tx,
                    plan.as_ref(),
                    subject,
                    &domain,
                    &candidates,
                    checked,
                    now_ms,
                    port_slices,
                )?,
            );
        }
    }
    Ok(Prefetch::Slices(SliceCut {
        at_ms: now_ms,
        domain,
        revision: domain_row.revision,
        scope,
        candidates,
        truncated,
        slices,
        deps: upstream,
    }))
}
