//! Missing, empty, current, stale, in-progress and unknown per slice
//! (R32-M4-01, PT-07): what `rflow partitions status ASSET` reads, from one
//! passive read of rows. Nothing is inferred from code versions, names or
//! times.
//!
//! | Status | Definition |
//! | --- | --- |
//! | `missing` | No record of the slice. An `empty` record is not missing |
//! | `empty` | The current record is accepted evidence that the slice is empty |
//! | `current` | The current record holds a value and is not stale |
//! | `stale` | Some input slice the slice read (an `asset_input` row of the invocation that wrote the current record, on a port whose mapping takes the slice to it) differs from that input slice's current record now: a newer commit, or a slice then missing that now has one |
//! | `in_progress` | An active reservation overlaps the slice, or an unfinished invocation of an unfinished run (one whose selection is in the asset's domain, at most [`OPEN_RUNS`] runs) requests it |
//! | `unknown` | The domain is retired, or the producing run's input pins are gone (its run was removed, or the record it pinned is), or its stored ports no longer map the slice |
//!
//! The current record of a slice is the newest by `(accepted_at_ms,
//! commit)`, whichever run wrote it. A slice in progress keeps its
//! underlying standing (`standing`: missing, empty, current, stale or
//! unknown). A port that maps from the run's selection rather than from a
//! partitioned output (or from a `reported` one) counts every slice it
//! pinned.

use super::document::{DomainSpec, ExtentSpec};
use super::pins::{Pins, StoreMembership};
use crate::assets::TaskAssets;
use crate::partition_domains::{ASSET_NOT_PARTITIONED, PARTITION_DOMAIN_UNKNOWN};
use crate::project::refusal;
use crate::*;
use flow_core::slices::{
    self, Domain, Mapping, Pinned, Selection, Selections, Slice, SliceState, map_slices, page,
};
use flow_store_api::partitions::{AssetInputState, Coverage, DomainState, SliceWindow};
use std::collections::{BTreeMap, BTreeSet};

/// The most unfinished runs one status read inspects for requested slices;
/// a reservation of a running invocation counts whatever this bound.
pub const OPEN_RUNS: u32 = 64;

/// A slice's status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Status {
    Missing,
    Empty,
    Current,
    Stale,
    InProgress,
    Unknown,
}

impl Status {
    pub const ALL: [Status; 6] = [
        Self::Missing,
        Self::Empty,
        Self::Current,
        Self::Stale,
        Self::InProgress,
        Self::Unknown,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Empty => "empty",
            Self::Current => "current",
            Self::Stale => "stale",
            Self::InProgress => "in_progress",
            Self::Unknown => "unknown",
        }
    }

    /// A status by name; `in-progress` is accepted as written in a trigger.
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "in-progress" => Some(Self::InProgress),
            _ => Self::ALL.into_iter().find(|status| status.as_str() == text),
        }
    }
}

/// Which slices of the asset's domain a status read covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Span {
    /// Every member at the read, within the asset's extent, paged.
    All,
    /// These keys.
    Keys(Vec<String>),
    /// `FIRST..LAST`, inclusive, of an ordered domain, paged.
    Range { first: String, last: String },
    /// The last N members at the read (time: closed windows), one page.
    Last(u32),
}

/// One status read.
#[derive(Debug, Clone)]
pub struct StatusQuery<'a> {
    pub asset: &'a str,
    pub span: Span,
    /// Keep only slices with this status (an in-progress slice is
    /// `in_progress`, whatever its standing).
    pub only: Option<Status>,
    /// A previous page's `next_after`.
    pub after: Option<&'a str>,
    pub limit: u32,
}

/// An input slice the producing invocation pinned that is not the current
/// record of that slice now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputChange {
    pub parameter: String,
    pub asset: String,
    pub key: String,
    /// The commit pinned (`None`: the slice was missing).
    pub pinned: Option<String>,
    /// The commit of the slice's current record now (`None`: no record).
    pub current: Option<String>,
}

/// An unfinished invocation that will write the slice.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Producer {
    pub run: String,
    pub task: String,
    /// It holds an active reservation of the slice.
    pub reserved: bool,
}

/// One slice's status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SliceStatus {
    pub key: String,
    /// Its state in the domain at the read (`required`, `nonexistent`,
    /// `out_of_range`).
    pub state: SliceState,
    pub status: Status,
    /// The status without in-progress work.
    pub standing: Status,
    /// Why it is unknown.
    pub reason: Option<&'static str>,
    /// The current record.
    pub record: Option<MaterializationRow>,
    /// A time slice's window.
    pub window: Option<SliceWindow>,
    /// Why it is stale.
    pub changed: Vec<InputChange>,
    /// Why it is in progress.
    pub producers: Vec<Producer>,
}

/// A page of an asset's slice statuses at one read.
#[derive(Debug, Clone)]
pub struct AssetStatus {
    pub asset: String,
    pub domain: flow_store_api::partitions::PartitionDomainRow,
    /// The domain revision the slices were read at (its current one).
    pub revision: i64,
    pub slices: Vec<SliceStatus>,
    /// Statuses of every slice of the page, before `only`.
    pub counts: BTreeMap<Status, u64>,
    pub next_after: Option<String>,
    /// More unfinished runs use the domain than one read inspects.
    pub open_runs_truncated: bool,
    /// The read's database time.
    pub now_ms: i64,
}

fn library(error: slices::Error) -> Error {
    match error {
        slices::Error::Diagnostic(why) => refusal(why.code.as_str(), why.message),
        slices::Error::Membership(why) => StoreError::Corrupt(why).into(),
    }
}

/// The domains to build `domain` from at their current revisions: it and,
/// for a multi domain, its dimensions.
fn current_domains<T: Tx + ?Sized>(
    tx: &mut T,
    root: &flow_store_api::partitions::PartitionDomainRow,
) -> Result<(BTreeMap<String, i64>, BTreeMap<String, String>)> {
    let mut revisions = BTreeMap::new();
    let mut documents = BTreeMap::new();
    let mut pending = vec![(root.name.clone(), root.revision)];
    while let Some((name, revision)) = pending.pop() {
        let definition = tx
            .load_partition_domain_revision(&name, revision)?
            .ok_or_else(|| {
                StoreError::Corrupt(format!(
                    "partition domain {name} has no revision {revision}"
                ))
            })?;
        if let Some(DomainSpec::Multi { dimensions }) =
            DomainSpec::of_document(&definition.document)
        {
            for dimension in dimensions {
                if revisions.contains_key(&dimension.domain) {
                    continue;
                }
                let row = tx
                    .load_partition_domain(&dimension.domain)?
                    .ok_or_else(|| {
                        StoreError::Corrupt(format!(
                            "dimension {} of {name} names no domain",
                            dimension.domain
                        ))
                    })?;
                pending.push((row.name, row.revision));
            }
        }
        revisions.insert(name.clone(), revision);
        documents.insert(name, definition.document);
    }
    Ok((revisions, documents))
}

/// The slices of `span` over `domain` at `pins` with `extent`.
fn span_slices<T: Tx + ?Sized>(
    tx: &mut T,
    pins: &Pins,
    domain: &str,
    extent: &slices::Extent,
    query: &StatusQuery<'_>,
) -> Result<(Vec<Slice>, Option<String>)> {
    let membership = StoreMembership::new(tx, &pins.revisions);
    let selections = Selections::new();
    let pinned = Pinned {
        cut_s: pins.cut_s,
        membership: &membership,
        selections: &selections,
    };
    let limit = query.limit as usize;
    let found = match &query.span {
        Span::Last(n) => map_slices(
            &pins.domains,
            &Mapping::Latest { n: *n },
            None,
            Some(domain),
            extent,
            &[],
            &pinned,
            limit,
        )
        .map(|slices| (slices, None)),
        span => {
            let selection = match span {
                Span::All => Selection::All,
                Span::Keys(keys) => Selection::keys(keys.iter().cloned()),
                Span::Range { first, last } => Selection::range(first, last),
                Span::Last(_) => unreachable!("handled above"),
            };
            page(
                &pins.domains,
                domain,
                &selection,
                extent,
                &pinned,
                query.after,
                limit,
            )
            .map(|page| (page.slices, page.next))
        }
    };
    if let Some(error) = membership.finish() {
        return Err(error.into());
    }
    found.map_err(library)
}

/// The unfinished invocations that will write slices of `asset`: active
/// reservations of the asset, and the required output slices of every
/// unfinished invocation of the unfinished runs selecting in `domain`.
fn producers<T: Tx + ?Sized>(
    tx: &mut T,
    asset: &str,
    domain: &str,
    limit: usize,
) -> Result<(BTreeMap<String, BTreeSet<Producer>>, bool)> {
    let mut out: BTreeMap<String, BTreeSet<Producer>> = BTreeMap::new();
    let whole = ScopeKey {
        kind: ScopeKind::Asset,
        name: asset.to_owned(),
        slice: String::new(),
    };
    for reservation in tx.load_scopes(&[whole], false)?.reservations {
        out.entry(reservation.scope.slice.clone())
            .or_default()
            .insert(Producer {
                run: reservation.run,
                task: reservation.task,
                reserved: true,
            });
    }
    let open = tx.load_open_run_partitions(domain, None, OPEN_RUNS)?;
    let truncated = open.len() == OPEN_RUNS as usize;
    for selection in open {
        let Some(summary) = tx.load_run_summary(&selection.run)? else {
            continue;
        };
        let mut after: Option<String> = None;
        loop {
            let page = tx.load_run_page(&selection.run, after.as_deref(), MAX_DISCOVERY_PAGE)?;
            let full = page.tasks.len() == MAX_DISCOVERY_PAGE as usize;
            after = page.tasks.last().map(|(row, _)| row.id.task.clone());
            for (row, _) in page.tasks {
                if row.state.is_terminal()
                    || !TaskAssets::parse(&row.assets)
                        .is_some_and(|assets| assets.outputs.contains_key(asset))
                {
                    continue;
                }
                let Some(stored) = super::completion::stored(&mut *tx, &summary.run, &row, limit)?
                else {
                    continue;
                };
                let Some(port) = stored.slices.outputs.get(asset) else {
                    continue;
                };
                for key in port.required() {
                    let producer = Producer {
                        run: row.id.run.clone(),
                        task: row.id.task.clone(),
                        reserved: false,
                    };
                    let reserved = out.get(key).is_some_and(|known| {
                        known
                            .iter()
                            .any(|p| p.run == producer.run && p.task == producer.task)
                    });
                    if !reserved {
                        out.entry(key.to_owned()).or_default().insert(producer);
                    }
                }
            }
            if !full {
                break;
            }
        }
    }
    Ok((out, truncated))
}

/// Per output key, per input parameter, the input keys it read (`None`:
/// every pinned slice of the port).
type Feeds = BTreeMap<String, BTreeMap<String, Option<BTreeSet<String>>>>;

/// The input slices each of `keys` of `asset` read when `invocation`
/// wrote it: per parameter, the keys its port maps the slice to, or `None`
/// for every pinned slice of the port (one that maps from the run's
/// selection, or from a reported output). `Ok(None)` when the invocation's
/// stored ports no longer compute.
fn feeds<T: Tx + ?Sized>(
    tx: &mut T,
    run: &RunRow,
    invocation: &InvocationRow,
    asset: &str,
    keys: &BTreeSet<String>,
    limit: usize,
) -> Result<Option<Feeds>> {
    let stored = match super::completion::stored(&mut *tx, run, invocation, limit) {
        Ok(Some(stored)) => stored,
        Ok(None) => return Ok(Some(BTreeMap::new())),
        Err(StoreError::Corrupt(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let Some(partitions) = &stored.assets.partitions else {
        return Ok(Some(BTreeMap::new()));
    };
    let pins = &stored.pins;
    let output = stored.slices.outputs.get(asset);
    let down = output
        .filter(|port| !port.reported)
        .and_then(|port| port.domain.clone());
    let membership = StoreMembership::new(&mut *tx, &pins.revisions);
    let pinned = Pinned {
        cut_s: pins.cut_s,
        membership: &membership,
        selections: &pins.selections,
    };
    let mut out: Feeds = BTreeMap::new();
    let mut broken = false;
    'ports: for input in &partitions.ports.inputs {
        // A port that maps from another output does not read this asset's
        // slices.
        if input.from.as_deref().is_some_and(|from| from != asset) {
            continue;
        }
        let sourced = stored.slices.outputs.values().any(|port| {
            port.domain.is_some()
                && !port.reported
                && input.from.as_deref().is_none_or(|from| from == port.asset)
        });
        let (Some(down), true) = (&down, sourced) else {
            for key in keys {
                out.entry(key.clone())
                    .or_default()
                    .insert(input.parameter.clone(), None);
            }
            continue;
        };
        let up = partitions
            .bindings
            .get(&input.asset)
            .map(|binding| binding.domain.as_str());
        let extent = match partitions.bindings.get(&input.asset) {
            Some(binding) => match binding.extent.extent(&pins.domains, &binding.domain) {
                Ok(extent) => extent,
                Err(_) => {
                    broken = true;
                    break 'ports;
                }
            },
            None => slices::Extent::default(),
        };
        let mapping = match &input.mapping {
            Some(mapping) => mapping.clone(),
            None => match slices::infer(&pins.domains, Some(down), up) {
                Ok(mapping) => mapping,
                Err(_) => {
                    broken = true;
                    break 'ports;
                }
            },
        };
        for key in keys {
            let mapped = map_slices(
                &pins.domains,
                &mapping,
                Some(down),
                up,
                &extent,
                std::slice::from_ref(key),
                &pinned,
                limit,
            );
            match mapped {
                Ok(slices) => {
                    out.entry(key.clone()).or_default().insert(
                        input.parameter.clone(),
                        Some(slices.into_iter().map(|slice| slice.key).collect()),
                    );
                }
                Err(_) => {
                    broken = true;
                    break 'ports;
                }
            }
        }
    }
    if let Some(error) = membership.finish() {
        return Err(error.into());
    }
    Ok((!broken).then_some(out))
}

/// How the slices `keys` of `asset` that invocation `(run, task)` wrote
/// stand against the input slices they read: per key, `Err(reason)` when
/// that cannot be judged, else the pinned input slices that are not their
/// slice's current record now.
type Verdict = std::result::Result<Vec<InputChange>, &'static str>;

fn judge<T: Tx + ?Sized>(
    tx: &mut T,
    run: &str,
    task: &str,
    asset: &str,
    keys: &BTreeSet<String>,
    limit: usize,
) -> Result<BTreeMap<String, Verdict>> {
    let gone = |reason: &'static str| keys.iter().map(|key| (key.clone(), Err(reason))).collect();
    let Some(summary) = tx.load_run_summary(run)? else {
        return Ok(gone("inputs_gone"));
    };
    let id = InvocationId {
        run: run.to_owned(),
        revision: summary.run.revision.clone(),
        task: task.to_owned(),
    };
    let Some(invocation) = tx.load_settle_context(&id)?.invocation else {
        return Ok(gone("inputs_gone"));
    };
    let Some(feeds) = feeds(tx, &summary.run, &invocation, asset, keys, limit)? else {
        return Ok(gone("mapping_unresolved"));
    };
    let pins = tx.load_asset_inputs(run, Some(task))?;
    let mut by_asset: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for pin in &pins {
        if pin.state != AssetInputState::OutOfRange {
            by_asset
                .entry(pin.asset.clone())
                .or_default()
                .push(pin.partition_key.clone());
        }
    }
    let mut current: BTreeMap<(String, String), String> = BTreeMap::new();
    for (asset, mut keys) in by_asset {
        keys.sort();
        keys.dedup();
        for record in tx.load_slice_records(&asset, &keys)? {
            let key = record.partition.clone().unwrap_or_default();
            current.insert((asset.clone(), key), record.commit);
        }
    }
    let mut out = BTreeMap::new();
    for key in keys {
        let read = feeds.get(key);
        let mut changed = Vec::new();
        let mut verdict: Verdict = Ok(Vec::new());
        for pin in &pins {
            if pin.state == AssetInputState::OutOfRange {
                continue;
            }
            // Only the input slices this slice read count.
            let counts = match read.and_then(|ports| ports.get(&pin.parameter)) {
                Some(Some(mapped)) => mapped.contains(&pin.partition_key),
                Some(None) => true,
                None => false,
            };
            if !counts {
                continue;
            }
            let now = current
                .get(&(pin.asset.clone(), pin.partition_key.clone()))
                .cloned();
            if now == pin.commit {
                continue;
            }
            if now.is_none() {
                // The record it pinned is gone and nothing replaced it.
                verdict = Err("inputs_gone");
                break;
            }
            changed.push(InputChange {
                parameter: pin.parameter.clone(),
                asset: pin.asset.clone(),
                key: pin.partition_key.clone(),
                pinned: pin.commit.clone(),
                current: now,
            });
        }
        out.insert(key.clone(), verdict.map(|_| changed));
    }
    Ok(out)
}

impl<S: Store> Engine<S> {
    /// The status of a page of `query.asset`'s slices ([`Status`]), from
    /// one passive read at the domain's current revision and the database
    /// time. An asset with no partition binding is refused
    /// (`ASSET_NOT_PARTITIONED`); so is a span the domain cannot page (an
    /// unordered range, `all` of a multi domain or of a time domain with
    /// no start), with the library's code.
    pub fn partition_status(&mut self, query: &StatusQuery<'_>) -> Result<AssetStatus> {
        let keys_valid = match &query.span {
            Span::Keys(keys) => {
                !keys.is_empty()
                    && keys.len() <= MAX_DISCOVERY_PAGE as usize
                    && keys.iter().all(|key| slices::key::valid_slice(key))
            }
            Span::Range { first, last } => {
                slices::key::valid_slice(first) && slices::key::valid_slice(last)
            }
            Span::Last(n) => (1..=MAX_DISCOVERY_PAGE).contains(n),
            Span::All => true,
        };
        require(
            structure::valid_asset_key(query.asset)
                && keys_valid
                && query.after.is_none_or(slices::key::valid_slice)
                && (1..=MAX_DISCOVERY_PAGE).contains(&query.limit),
        )?;
        let limit = self.limits.port_slices;
        let mut tx = self.store.begin(Intent::Read)?;
        let (_, now_ms) = tx.load_deployment()?;
        let asset = query.asset;
        let binding = tx.load_asset_partition(asset)?.ok_or_else(|| {
            refusal(
                ASSET_NOT_PARTITIONED,
                format!("asset {asset} is bound to no partition domain"),
            )
        })?;
        let domain = tx.load_partition_domain(&binding.domain)?.ok_or_else(|| {
            refusal(
                PARTITION_DOMAIN_UNKNOWN,
                format!(
                    "asset {asset} is bound to {}, which is not registered",
                    binding.domain
                ),
            )
        })?;
        let (revisions, documents) = current_domains(&mut tx, &domain)?;
        let pins = Pins::new(revisions, documents, Selections::new(), now_ms)
            .map_err(|why| StoreError::Corrupt(format!("domain {}: {why}", domain.name)))?;
        let extent: ExtentSpec = serde_json::from_str(&binding.document).map_err(|_| {
            StoreError::Corrupt(format!("the partition binding of {asset} does not parse"))
        })?;
        let extent = extent
            .extent(&pins.domains, &domain.name)
            .map_err(library)?;
        let (found, next_after) = span_slices(&mut tx, &pins, &domain.name, &extent, query)?;
        let keys: Vec<String> = found.iter().map(|slice| slice.key.clone()).collect();
        let records: BTreeMap<String, MaterializationRow> = if keys.is_empty() {
            BTreeMap::new()
        } else {
            let mut sorted = keys.clone();
            sorted.sort();
            sorted.dedup();
            tx.load_slice_records(asset, &sorted)?
                .into_iter()
                .map(|record| (record.partition.clone().unwrap_or_default(), record))
                .collect()
        };
        let (working, open_runs_truncated) = producers(&mut tx, asset, &domain.name, limit)?;
        // The value records of the page, by the invocation that wrote them.
        let mut written: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
        for (key, record) in &records {
            if record.coverage == Coverage::Value {
                written
                    .entry((record.run.clone(), record.task.clone()))
                    .or_default()
                    .insert(key.clone());
            }
        }
        let mut judged: BTreeMap<String, Verdict> = BTreeMap::new();
        for ((run, task), keys) in &written {
            judged.extend(judge(&mut tx, run, task, asset, keys, limit)?);
        }
        let retired = domain.state == DomainState::Retired;
        let time = match pins.domains.get(&domain.name) {
            Ok(Domain::Time(time)) => Some(time),
            _ => None,
        };
        let mut counts: BTreeMap<Status, u64> = BTreeMap::new();
        let mut slices_out = Vec::new();
        for slice in found {
            let record = records.get(&slice.key).cloned();
            let mut changed = Vec::new();
            let (standing, reason) = if retired {
                (Status::Unknown, Some("domain_retired"))
            } else {
                match &record {
                    None => (Status::Missing, None),
                    Some(record) if record.coverage == Coverage::Empty => (Status::Empty, None),
                    Some(_) => match &judged[&slice.key] {
                        Err(reason) => (Status::Unknown, Some(*reason)),
                        Ok(found) if found.is_empty() => (Status::Current, None),
                        Ok(found) => {
                            changed = found.clone();
                            (Status::Stale, None)
                        }
                    },
                }
            };
            let producers: Vec<Producer> = working
                .get(&slice.key)
                .into_iter()
                .chain(working.get(""))
                .flatten()
                .cloned()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let status = if producers.is_empty() || retired {
                standing
            } else {
                Status::InProgress
            };
            *counts.entry(status).or_default() += 1;
            if query.only.is_some_and(|only| only != status) {
                continue;
            }
            let window = time
                .and_then(|time| time.window(&slice.key).ok())
                .map(|window| SliceWindow {
                    start_s: window.start_s,
                    end_s: window.end_s,
                });
            slices_out.push(SliceStatus {
                key: slice.key,
                state: slice.state,
                status,
                standing,
                reason,
                record,
                window,
                changed,
                producers,
            });
        }
        let revision = domain.revision;
        Ok(AssetStatus {
            asset: asset.to_owned(),
            domain,
            revision,
            slices: slices_out,
            counts,
            next_after,
            open_runs_truncated,
            now_ms,
        })
    }
}

/// Whether `child` names only slices `parent` selects, per domain, at the
/// pins of a linked run (its parent's revisions). `Err` names the first
/// domain or slice outside the parent's selection.
pub fn within(
    pins: &Pins,
    parent: &Selections,
    membership: &dyn slices::Membership,
    limit: usize,
) -> std::result::Result<std::result::Result<(), String>, slices::Error> {
    let keys = |selections: &Selections, domain: &str, selection: &Selection| {
        let pinned = Pinned {
            cut_s: pins.cut_s,
            membership,
            selections,
        };
        page(
            &pins.domains,
            domain,
            selection,
            &slices::Extent::default(),
            &pinned,
            None,
            limit,
        )
        .map(|page| {
            page.slices
                .into_iter()
                .map(|slice| slice.key)
                .collect::<BTreeSet<_>>()
        })
    };
    for (domain, selection) in pins.selections.iter() {
        let Some(wider) = parent.get(domain) else {
            return Ok(Err(format!("the parent run selects nothing of {domain}")));
        };
        if selection == wider {
            continue;
        }
        let named = keys(&pins.selections, domain, selection)?;
        let allowed = keys(parent, domain, wider)?;
        if let Some(outside) = named.iter().find(|key| !allowed.contains(*key)) {
            return Ok(Err(format!(
                "partition {outside} of {domain} is not in the parent run's selection"
            )));
        }
    }
    Ok(Ok(()))
}
