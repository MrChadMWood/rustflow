//! Partition backfills (R32-M4-01 section 6.3, PT-09): a backfill whose
//! membership is a span of one partition domain, run `chunk` partitions
//! per member.
//!
//! The domain may be a multi domain: its span is the selection a plain
//! run takes (keys, or a range varying one time dimension; `all` would
//! enumerate a product and is refused), its members are multi keys in
//! that order (keys in byte order: first dimension, then the next; a range
//! in time order), and each member's run selects its keys.
//!
//! - **Membership kind `partitions`:** `(domain, pinned revisions, range |
//!   all | keys)`. Creation pins every domain the flow's plan uses at its
//!   current revision, and the campaign's cut (its creation second, which
//!   closes a time domain's `all`). The membership is paged lazily from
//!   those pins (calendar arithmetic, or member rows by ordinal), so it
//!   stores no row per member and a key retired or reintroduced later does
//!   not change it (R32-S10). Each member's run carries the pins in its
//!   context (`partition_revisions`), so the run reads the membership the
//!   campaign pinned, including an `all` mapping's upstream keys
//!   (R32-S12).
//! - **`chunk`:** at most this many partitions per member run, taken in
//!   domain order from the partitions the reprocess rule runs. A member's
//!   key is its first partition's key; its run selects its partitions
//!   (`context.partitions`: a range when they are consecutive windows of a
//!   time domain, else keys).
//! - **Reprocess rule, per partition, at admission:** read from the status
//!   of the flow's partitioned outputs in the domain
//!   ([`crate::partition::status`], PT-07): `missing` runs a partition one
//!   of them has no record of, `stale` one some of them is stale at, `all`
//!   every partition. `failed` reads the members of the earlier campaigns
//!   of the flow over the same domain (`prior`, latest first, as a `--keys`
//!   campaign does): a partition whose newest member run failed or was
//!   cancelled runs, unless every one of the campaign's assets has a
//!   record of it accepted after that run ended (written since by another
//!   run, as `rflow partitions status` shows it); one whose newest member
//!   run succeeded, or that was so written since, does not (`succeeded`);
//!   and one no earlier member ran falls back to `missing`.
//!   A partition in progress elsewhere (by its status, or an earlier
//!   member still open) is passed over, as is one the rule does not run;
//!   each is counted by why in the cursor (`kept`).
//! - **Coverage by slice** ([`slice_coverage`]): the partitions of the
//!   campaign's requests by state and outcome, and those whose member run
//!   recorded a value or an accepted empty slice.

use super::admit::{Admitted, Member, Policy, Standing};
use super::backfill::{Cursor, Definition, Reprocess};
use crate::partition::status::{self, Span, Status, StatusQuery};
use crate::partition::{StoreMembership, document};
use crate::project::{Value as Setting, refusal};
use crate::*;
use flow_core::slices::{
    self, Domain, Domains, Extent, Pinned as SlicePin, Selection, Selections, SliceState,
};
use flow_model::identity::blob_digest;
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// The default `chunk`.
pub const DEFAULT_CHUNK: u32 = 1;
/// The largest `chunk`: partitions one member runs.
pub const MAX_CHUNK: u32 = 1024;
/// Partitions one evaluation examines at most.
pub const SLICE_SCAN: usize = 1024;
/// The most keys a `keys` membership names.
pub const MAX_PARTITION_KEYS: usize = 4096;
/// Partitions read per page (and per status read).
const PAGE: usize = MAX_DISCOVERY_PAGE as usize;
/// The longest member key: a key above it is named by its digest.
const MAX_MEMBER_KEY: usize = 64;

/// A partition campaign, as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Campaign {
    pub domain: String,
    pub selection: Selection,
    /// Every domain of the pinned plan at its revision at creation.
    pub revisions: BTreeMap<String, i64>,
    /// The creation second: a time domain's `all` ends at the last window
    /// closed by it.
    pub cut_s: i64,
    pub chunk: u32,
    /// The partitioned outputs the reprocess rule reads.
    pub assets: Vec<String>,
    /// The assets named by `--asset`: each member's run selects them
    /// (`context.select`); empty, the whole flow runs.
    pub select: Vec<String>,
}

fn invalid(message: impl Into<String>) -> Error {
    refusal(super::backfill::BACKFILL_INVALID, message)
}

fn library(error: slices::Error) -> Error {
    match error {
        slices::Error::Diagnostic(why) => refusal(why.code.as_str(), why.message),
        slices::Error::Membership(why) => StoreError::Corrupt(why).into(),
    }
}

fn derived(path: &str, value: Json) -> Setting {
    Setting {
        path: path.to_owned(),
        value,
        origin: "derived".to_owned(),
        source: "rflow backfills create".to_owned(),
    }
}

/// Check a selection's shape before the store: keys are slice keys, at
/// most [`MAX_PARTITION_KEYS`].
pub(crate) fn check_selection(selection: &Selection) -> Result<()> {
    let bad = match selection {
        Selection::Keys(keys) => {
            if keys.is_empty() || keys.len() > MAX_PARTITION_KEYS {
                return Err(invalid(format!(
                    "a partition list holds 1 to {MAX_PARTITION_KEYS} keys, not {}",
                    keys.len()
                )));
            }
            keys.iter().find(|key| !slices::key::valid_slice(key))
        }
        Selection::Range { first, last } => [first, last]
            .into_iter()
            .find(|key| !slices::key::valid_slice(key)),
        Selection::All => None,
    };
    match bad {
        Some(key) => Err(invalid(format!("{key:?} is not a partition key"))),
        None => Ok(()),
    }
}

/// The partitioned outputs of `plan` bound to `domain`: assets a task
/// materializes through a port that is not `reported`, ascending.
pub(crate) fn outputs(plan: &PlanSpec, domain: &str) -> Vec<String> {
    let facet = &plan.partitions;
    let mut out = BTreeSet::new();
    for (task, assets) in &plan.assets {
        for asset in assets.outputs.keys() {
            let bound = facet
                .assets
                .get(asset)
                .is_some_and(|binding| binding.domain == domain);
            let reported = facet
                .ports
                .get(task)
                .and_then(|ports| ports.outputs.get(asset))
                .is_some_and(|port| port.reported);
            if bound && !reported {
                out.insert(asset.clone());
            }
        }
    }
    out.into_iter().collect()
}

/// The pinned domains of `revisions`, built from their definitions.
pub(crate) fn domains_at<T: Tx + ?Sized>(
    tx: &mut T,
    revisions: &BTreeMap<String, i64>,
) -> Result<Domains> {
    let mut documents = BTreeMap::new();
    for (domain, revision) in revisions {
        let stored = tx
            .load_partition_domain_revision(domain, *revision)?
            .ok_or_else(|| {
                StoreError::Corrupt(format!(
                    "partition domain {domain} has no definition at revision {revision}"
                ))
            })?;
        documents.insert(domain.clone(), stored.document);
    }
    document::build(&documents).map_err(|why| StoreError::Corrupt(why.message).into())
}

/// The extent of `asset` in its domain from `plan` (the default when it
/// declares none).
fn extent_of(plan: &PlanSpec, asset: &str, domains: &Domains, domain: &str) -> Result<Extent> {
    let spec = plan
        .partitions
        .assets
        .get(asset)
        .map(|binding| binding.extent.clone())
        .unwrap_or_default();
    spec.extent(domains, domain).map_err(library)
}

/// Read in `tx` what a new partition campaign of `revision` (the flow's
/// current plan) pins, adding it to `values`: the domain (when not named),
/// each domain's revision, the cut and the outputs the reprocess rule
/// reads. `select` (`--asset`) narrows those outputs and must name some of
/// them.
pub(crate) fn pin<T: Tx>(
    tx: &mut T,
    revision: &str,
    named: Option<&str>,
    selection: &Selection,
    select: &[String],
    values: &mut Vec<Setting>,
) -> Result<()> {
    let plan = tx
        .load_plan(revision)?
        .and_then(|document| PlanSpec::parse(&document))
        .ok_or_else(|| StoreError::Corrupt(format!("plan {revision}")))?;
    let bound: BTreeSet<&str> = plan
        .partitions
        .assets
        .values()
        .map(|binding| binding.domain.as_str())
        .collect();
    let domain = match named {
        Some(domain) => domain.to_owned(),
        None => match bound.iter().collect::<Vec<_>>().as_slice() {
            [domain] => (**domain).to_owned(),
            [] => return Err(invalid("the flow has no partitioned assets")),
            several => {
                return Err(invalid(format!(
                    "the flow's assets use domains {}; name one as --partitions DOMAIN=...",
                    several.iter().map(|d| **d).collect::<Vec<_>>().join(", ")
                )));
            }
        },
    };
    if !plan.partitions.domains.contains_key(&domain) {
        return Err(invalid(format!(
            "the flow uses no partition domain {domain}"
        )));
    }
    let mut assets = outputs(&plan, &domain);
    if !select.is_empty() {
        if let Some(other) = select.iter().find(|asset| !assets.contains(asset)) {
            return Err(invalid(format!(
                "--asset {other} is not a partitioned output of domain {domain} in the flow"
            )));
        }
        assets = select.to_vec();
    }
    if assets.is_empty() {
        return Err(invalid(format!(
            "the flow materializes no asset of domain {domain}"
        )));
    }
    let mut revisions = BTreeMap::new();
    for name in plan.partitions.domains.keys() {
        match tx.load_partition_domain(name)? {
            Some(row) if row.state == flow_store_api::partitions::DomainState::Active => {
                revisions.insert(name.clone(), row.revision);
            }
            Some(_) => {
                return Err(invalid(format!("partition domain {name} is retired")));
            }
            None => {
                return Err(invalid(format!(
                    "partition domain {name} is not registered; apply the project"
                )));
            }
        }
    }
    let (_, now_ms) = tx.load_deployment()?;
    let cut_s = now_ms.div_euclid(1000);
    // The span must page at the pins: its keys are keys of the domain and
    // a time domain's `all` has a start.
    let domains = domains_at(tx, &revisions)?;
    Selections::new()
        .with(&domain, selection.clone())
        .validate(&domains)
        .map_err(library)?;
    let extent = extent_of(&plan, &assets[0], &domains, &domain)?;
    {
        let membership = StoreMembership::new(&mut *tx, &revisions);
        let none = Selections::new();
        let pinned = SlicePin {
            cut_s,
            membership: &membership,
            selections: &none,
        };
        let paged = slices::page(&domains, &domain, selection, &extent, &pinned, None, 1);
        if let Some(error) = membership.finish() {
            return Err(error.into());
        }
        paged.map_err(library)?;
    }
    if named.is_none() {
        values.push(derived("membership.domain", json!(domain)));
    }
    values.push(derived("membership.revisions", json!(revisions)));
    values.push(derived("membership.cut", json!(cut_s)));
    values.push(derived("membership.assets", json!(assets)));
    Ok(())
}

/// Read a stored partition membership.
pub(crate) fn campaign(
    get: &dyn Fn(&str) -> Option<Json>,
) -> std::result::Result<Campaign, String> {
    let domain = get("membership.domain")
        .and_then(|v| v.as_str().map(str::to_owned))
        .ok_or("membership.domain is missing")?;
    let selection = get("membership.selection").ok_or("membership.selection is missing")?;
    let selection = Selections::parse(&json!({ domain.clone(): selection }))
        .ok()
        .and_then(|parsed| parsed.get(&domain).cloned())
        .ok_or("membership.selection is not a selection")?;
    let revisions: BTreeMap<String, i64> = get("membership.revisions")
        .and_then(|v| serde_json::from_value(v).ok())
        .ok_or("membership.revisions is not a map of revisions")?;
    let assets: Vec<String> = get("membership.assets")
        .and_then(|v| serde_json::from_value(v).ok())
        .filter(|assets: &Vec<String>| !assets.is_empty())
        .ok_or("membership.assets is not a list of assets")?;
    let chunk = get("chunk")
        .and_then(|v| v.as_u64())
        .and_then(|n| u32::try_from(n).ok())
        .filter(|n| (1..=MAX_CHUNK).contains(n))
        .ok_or("chunk is out of range")?;
    let select: Vec<String> = match get("membership.select") {
        None => Vec::new(),
        Some(v) => serde_json::from_value(v).map_err(|_| "membership.select is not a list")?,
    };
    Ok(Campaign {
        select,
        cut_s: get("membership.cut")
            .and_then(|v| v.as_i64())
            .ok_or("membership.cut is missing")?,
        domain,
        selection,
        revisions,
        chunk,
        assets,
    })
}

/// The run context of a member over `keys` of the campaign.
fn member_context(
    name: &str,
    definition: &Definition,
    campaign: &Campaign,
    key: &str,
    selection: &Selection,
) -> Result<String> {
    let mut document = json!({
        "automation": name,
        "kind": "backfill",
        "key": key,
        crate::partition::CONTEXT_FIELD: { campaign.domain.clone(): selection.to_json() },
        crate::partition::REVISIONS_FIELD: campaign.revisions,
    });
    if !definition.exclude.is_empty() {
        document[crate::link::EXCLUDE] = json!(definition.exclude);
    }
    if !campaign.select.is_empty() {
        document[crate::link::SELECT] = json!({"assets": campaign.select});
    }
    crate::context_document(&document).map_err(|found| Error::Invalid(vec![found]))
}

/// The member key of a chunk starting at `first`.
fn member_key(first: &str) -> String {
    if valid_key(first) && first.len() <= MAX_MEMBER_KEY {
        return first.to_owned();
    }
    let digest = blob_digest(first.as_bytes());
    let hex = digest.strip_prefix("sha256:").unwrap_or(&digest);
    format!("p-{}", &hex[..16])
}

/// One partition read from the membership: its position, key and, when
/// it is not run, why.
#[derive(Debug, Clone)]
struct Scanned {
    at: i64,
    key: String,
    not_run: Option<&'static str>,
}

/// A member: its first and last position, key, partitions and context.
#[derive(Debug, Clone)]
pub(crate) struct Chunk {
    pub first: i64,
    pub last: i64,
    pub key: String,
    pub context: String,
}

/// The lazy page reader of a campaign after a cursor.
pub(crate) struct Scan {
    domains: Domains,
    extent: Extent,
    buffer: VecDeque<Scanned>,
    /// The last key read from the membership.
    page_after: Option<String>,
    /// The membership has no partition after `page_after`.
    exhausted: bool,
    /// The position of the last partition read.
    at: i64,
    /// The position of the last partition taken into a chunk or passed.
    pub consumed: i64,
    /// Partitions read in this evaluation.
    pub scanned: usize,
    /// Keys read, by position.
    pub keys: BTreeMap<i64, String>,
    /// Partitions not run: position, key and why.
    pub passed: Vec<(i64, String, &'static str)>,
}

impl Scan {
    /// Open the campaign of `definition` (stored on `revision`, its pinned
    /// plan) after position `after`, the cursor's `slice`.
    pub(crate) fn open<T: Tx>(
        tx: &mut T,
        revision: &str,
        campaign: &Campaign,
        after: i64,
        slice: Option<&str>,
    ) -> Result<Self> {
        let plan = tx
            .load_plan(revision)?
            .and_then(|document| PlanSpec::parse(&document))
            .ok_or_else(|| StoreError::Corrupt(format!("plan {revision}")))?;
        let domains = domains_at(tx, &campaign.revisions)?;
        let extent = extent_of(&plan, &campaign.assets[0], &domains, &campaign.domain)?;
        Ok(Self {
            domains,
            extent,
            buffer: VecDeque::new(),
            page_after: slice.map(str::to_owned),
            exhausted: false,
            at: after,
            consumed: after,
            scanned: 0,
            keys: BTreeMap::new(),
            passed: Vec::new(),
        })
    }

    /// Read the next page of the membership into the buffer, deciding
    /// each partition by the reprocess rule.
    fn fill<T: Tx>(
        &mut self,
        tx: &mut T,
        campaign: &Campaign,
        definition: &Definition,
        now_ms: i64,
        limit: usize,
    ) -> Result<()> {
        let reprocess = definition.reprocess;
        let room = PAGE.min(SLICE_SCAN - self.scanned);
        let page = {
            let membership = StoreMembership::new(&mut *tx, &campaign.revisions);
            let none = Selections::new();
            let pinned = SlicePin {
                cut_s: campaign.cut_s,
                membership: &membership,
                selections: &none,
            };
            let page = slices::page(
                &self.domains,
                &campaign.domain,
                &campaign.selection,
                &self.extent,
                &pinned,
                self.page_after.as_deref(),
                room,
            );
            if let Some(error) = membership.finish() {
                return Err(error.into());
            }
            page.map_err(library)?
        };
        if page.next.is_none() {
            self.exhausted = true;
        }
        let candidates: Vec<String> = page
            .slices
            .iter()
            .filter(|slice| slice.state == SliceState::Required)
            .map(|slice| slice.key.clone())
            .collect();
        let decided = if reprocess == Reprocess::All || candidates.is_empty() {
            BTreeMap::new()
        } else {
            decide(
                tx,
                campaign,
                reprocess,
                &definition.prior,
                &candidates,
                now_ms,
                limit,
            )?
        };
        for slice in page.slices {
            self.at += 1;
            self.scanned += 1;
            self.page_after = Some(slice.key.clone());
            self.keys.insert(self.at, slice.key.clone());
            let not_run = match slice.state {
                SliceState::Required => decided.get(&slice.key).copied().flatten(),
                SliceState::Nonexistent => Some("nonexistent"),
                SliceState::OutOfRange => Some("out_of_range"),
            };
            self.buffer.push_back(Scanned {
                at: self.at,
                key: slice.key,
                not_run,
            });
        }
        Ok(())
    }

    /// The next member after what was taken: at most `chunk` partitions
    /// the rule runs, fewer at the end of the membership, at the scan
    /// bound, or when their keys would not fit a run context. `None`: no
    /// partition to run is left in this evaluation; [`Self::ended`] says
    /// whether the membership is.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn next_chunk<T: Tx>(
        &mut self,
        tx: &mut T,
        name: &str,
        definition: &Definition,
        campaign: &Campaign,
        now_ms: i64,
        limit: usize,
    ) -> Result<Option<Chunk>> {
        let time = match self.domains.get(&campaign.domain) {
            Ok(Domain::Time(time)) => Some(time.clone()),
            _ => None,
        };
        let budget = {
            let empty = member_context(
                name,
                definition,
                campaign,
                &"k".repeat(MAX_MEMBER_KEY),
                &Selection::Keys(Vec::new()),
            )?;
            CONTEXT_BYTES.saturating_sub(empty.len() + 16)
        };
        let mut keys: Vec<String> = Vec::new();
        let (mut first, mut last) = (0, 0);
        let mut contiguous = true;
        let mut bytes = 0usize;
        loop {
            if self.buffer.is_empty() {
                if self.exhausted || self.scanned >= SLICE_SCAN {
                    break;
                }
                self.fill(tx, campaign, definition, now_ms, limit)?;
                continue;
            }
            let scanned = self.buffer.pop_front().expect("not empty");
            if let Some(why) = scanned.not_run {
                // A gap ends a run of consecutive windows.
                contiguous &= keys.is_empty();
                self.consumed = scanned.at;
                self.passed.push((scanned.at, scanned.key, why));
                continue;
            }
            let follows = match (&time, keys.last()) {
                (Some(time), Some(previous)) => time
                    .next(previous)
                    .is_ok_and(|(next, _)| next == scanned.key),
                (Some(_), None) => true,
                (None, _) => false,
            };
            let ranged = contiguous && follows;
            let grown = bytes + scanned.key.len() + 3;
            if !keys.is_empty() && !ranged && grown > budget {
                self.buffer.push_front(scanned);
                break;
            }
            if keys.is_empty() {
                first = scanned.at;
            }
            contiguous = ranged;
            bytes = grown;
            self.consumed = scanned.at;
            last = scanned.at;
            keys.push(scanned.key);
            if keys.len() >= campaign.chunk as usize {
                break;
            }
        }
        if keys.is_empty() {
            return Ok(None);
        }
        let selection = match (keys.as_slice(), contiguous && time.is_some()) {
            ([one], _) => Selection::keys([one.clone()]),
            ([head, .., tail], true) => Selection::range(head, tail),
            _ => Selection::keys(keys.iter().cloned()),
        };
        let key = member_key(&keys[0]);
        let context = member_context(name, definition, campaign, &key, &selection)?;
        Ok(Some(Chunk {
            first,
            last,
            key,
            context,
        }))
    }

    /// Whether the membership has no partition left after what was read,
    /// and nothing read is left unconsumed.
    pub(crate) fn ended(&self) -> bool {
        self.exhausted && self.buffer.is_empty()
    }
}

/// The members of one evaluation, as [`super::admit::admit`] pulls them.
struct Members<'a, T: Tx> {
    tx: &'a mut T,
    scan: Scan,
    name: &'a str,
    definition: &'a Definition,
    campaign: &'a Campaign,
    now_ms: i64,
    limit: usize,
    /// Chunks yielded: first and last position.
    yielded: Vec<(i64, i64)>,
}

impl<T: Tx> Iterator for Members<'_, T> {
    type Item = Result<Member>;

    fn next(&mut self) -> Option<Self::Item> {
        let chunk = self.scan.next_chunk(
            self.tx,
            self.name,
            self.definition,
            self.campaign,
            self.now_ms,
            self.limit,
        );
        match chunk {
            Err(error) => Some(Err(error)),
            Ok(None) => None,
            Ok(Some(chunk)) => {
                self.yielded.push((chunk.first, chunk.last));
                Some(Ok(Member {
                    key: chunk.key,
                    flow: self.definition.flow.clone(),
                    context: chunk.context,
                    ordinal: Some(chunk.first),
                    skip: None,
                }))
            }
        }
    }
}

/// Admit the next members of partition campaign `name` (pinned plan
/// `revision`) after `cursor`: the requests, the cursor they leave,
/// whether the membership is consumed, and the partitions passed over.
#[allow(clippy::too_many_arguments)]
pub(crate) fn admit_chunks<T: Tx>(
    tx: &mut T,
    name: &str,
    revision: &str,
    definition: &Definition,
    campaign: &Campaign,
    cursor: &Cursor,
    now_ms: i64,
    policy: &Policy,
    standing: Standing,
    evaluation: i64,
) -> Result<(Admitted, Cursor, bool, Vec<Json>)> {
    let scan = Scan::open(
        tx,
        revision,
        campaign,
        cursor.after,
        cursor.slice.as_deref(),
    )?;
    let mut members = Members {
        tx,
        scan,
        name,
        definition,
        campaign,
        now_ms,
        limit: MAX_DISCOVERY_PAGE as usize,
        yielded: Vec::new(),
    };
    let admitted = super::admit::admit(name, evaluation, now_ms, policy, standing, &mut members)?;
    let Members { scan, yielded, .. } = members;
    // Consumed: everything before the first chunk admit did not take;
    // with every chunk taken, everything taken or passed.
    let taken = admitted.requests.len();
    let (through, all_taken) = match yielded.get(taken) {
        Some((first, _)) => (*first - 1, false),
        None => (scan.consumed, true),
    };
    let passed: Vec<_> = scan
        .passed
        .iter()
        .filter(|(at, ..)| *at <= through)
        .collect();
    let mut next = cursor.clone();
    if through > cursor.after {
        let partitions = taken
            .checked_sub(1)
            .map(|i| {
                yielded[..=i]
                    .iter()
                    .map(|(f, l)| (l - f + 1) as u64)
                    .sum::<u64>()
            })
            .unwrap_or(0);
        next.after = through;
        next.slice = Some(
            scan.keys
                .get(&through)
                .cloned()
                .ok_or_else(|| StoreError::Corrupt(format!("backfill {name}: lost position")))?,
        );
        next.consumed += partitions;
        for (_, _, why) in &passed {
            *next.kept.entry((*why).to_owned()).or_default() += 1;
        }
        if let Some(last) = &admitted.last {
            next.last = Some(last.key.clone());
        }
    }
    let done = scan.ended() && all_taken;
    let passed = passed
        .iter()
        .map(|(_, key, why)| json!({"key": key, "status": why}))
        .collect();
    Ok((admitted, next, done, passed))
}

/// Why each of `keys` is not run under `reprocess` (`None`: it runs), from
/// the status of the campaign's outputs now and, under `failed`, the
/// member runs of the `prior` campaigns.
fn decide<T: Tx>(
    tx: &mut T,
    campaign: &Campaign,
    reprocess: Reprocess,
    prior: &[String],
    keys: &[String],
    now_ms: i64,
    limit: usize,
) -> Result<BTreeMap<String, Option<&'static str>>> {
    let earlier = match reprocess {
        Reprocess::Failed => earlier(tx, campaign, prior, keys, now_ms)?,
        _ => BTreeMap::new(),
    };
    let mut seen: BTreeMap<String, Vec<(Status, Status)>> = BTreeMap::new();
    // Per key, the acceptance time of each asset's current record.
    let mut accepted: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for asset in &campaign.assets {
        let read = status::read(
            tx,
            &StatusQuery {
                asset,
                span: Span::Keys(keys.to_vec()),
                only: None,
                after: None,
                limit: keys.len() as u32,
            },
            limit,
            now_ms,
        );
        match read {
            Ok(found) => {
                for slice in found.slices {
                    if let Some(record) = &slice.record {
                        accepted
                            .entry(slice.key.clone())
                            .or_default()
                            .push(record.accepted_at_ms);
                    }
                    seen.entry(slice.key)
                        .or_default()
                        .push((slice.status, slice.standing));
                }
            }
            // A binding or domain the status read refuses: unknown.
            Err(Error::Invalid(_)) => {
                for key in keys {
                    seen.entry(key.clone())
                        .or_default()
                        .push((Status::Unknown, Status::Unknown));
                }
            }
            Err(error) => return Err(error),
        }
    }
    Ok(keys
        .iter()
        .map(|key| {
            let found = seen.get(key).map(Vec::as_slice).unwrap_or(&[]);
            let times = accepted.get(key).map(Vec::as_slice).unwrap_or(&[]);
            let earlier = earlier
                .get(key)
                .copied()
                .map(|earlier| since(earlier, times, campaign.assets.len()));
            (key.clone(), judge(reprocess, found, earlier))
        })
        .collect())
}

/// Where the newest member run of an earlier campaign leaves a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Earlier {
    Succeeded,
    /// It failed or was cancelled; its run ended then.
    Failed {
        ended_ms: i64,
    },
    Open,
}

/// A failed `earlier` member's partition is written since when each of the
/// campaign's `assets` outputs has a current record (its acceptance times
/// in `accepted`) accepted after the member's run ended: it then counts as
/// succeeded.
pub(crate) fn since(earlier: Earlier, accepted: &[i64], assets: usize) -> Earlier {
    match earlier {
        Earlier::Failed { ended_ms }
            if assets > 0
                && accepted.len() == assets
                && accepted.iter().all(|at| *at > ended_ms) =>
        {
            Earlier::Succeeded
        }
        other => other,
    }
}

/// Why `reprocess failed` does not run a partition whose newest earlier
/// member run succeeded.
pub const SUCCEEDED: &str = "succeeded";

/// Whether a partition with the outputs' `(status, standing)` runs under
/// `reprocess`: `None` runs it, else why not. Under `failed`, `earlier` is
/// where the newest member run of an earlier campaign left it (`None`: no
/// earlier member ran it, and the `missing` rule decides).
pub(crate) fn judge(
    reprocess: Reprocess,
    found: &[(Status, Status)],
    earlier: Option<Earlier>,
) -> Option<&'static str> {
    if found
        .iter()
        .any(|(status, _)| *status == Status::InProgress)
    {
        return Some(Status::InProgress.as_str());
    }
    let wanted = match (reprocess, earlier) {
        (Reprocess::All, _) => return None,
        (Reprocess::Failed, Some(Earlier::Failed { .. })) => return None,
        (Reprocess::Failed, Some(Earlier::Succeeded)) => return Some(SUCCEEDED),
        (Reprocess::Failed, Some(Earlier::Open)) => return Some(Status::InProgress.as_str()),
        (Reprocess::Stale, _) => Status::Stale,
        (Reprocess::Missing | Reprocess::Failed, _) => Status::Missing,
    };
    if found.iter().any(|(_, standing)| *standing == wanted) {
        return None;
    }
    [
        Status::Unknown,
        Status::Missing,
        Status::Stale,
        Status::Empty,
        Status::Current,
    ]
    .into_iter()
    .find(|status| found.iter().any(|(_, standing)| standing == status))
    .map(Status::as_str)
    .or(Some(Status::Unknown.as_str()))
}

/// Where the newest member run of the `prior` campaigns (latest first)
/// that are partition campaigns over `campaign`'s domain leaves each of
/// `keys`; a key no such member ran (or only skipped) is absent. A prior
/// of `chunk: 1` names each partition's member by its key; a chunked one
/// is read whole, its members' selections expanded at its pins.
fn earlier<T: Tx>(
    tx: &mut T,
    campaign: &Campaign,
    prior: &[String],
    keys: &[String],
    now_ms: i64,
) -> Result<BTreeMap<String, Earlier>> {
    let mut out: BTreeMap<String, Earlier> = BTreeMap::new();
    let mut ends: BTreeMap<String, i64> = BTreeMap::new();
    let wanted: BTreeSet<&str> = keys.iter().map(String::as_str).collect();
    for name in prior {
        if out.len() == wanted.len() {
            break;
        }
        let Some(row) = tx.load_automation(name)? else {
            continue;
        };
        let other = match super::backfill::definition(&row.document) {
            Ok(Definition {
                pinned: super::backfill::Pinned::Partitions(other),
                ..
            }) if other.domain == campaign.domain => other,
            _ => continue,
        };
        let domains = domains_at(tx, &other.revisions)?;
        let mut found: Vec<(Vec<String>, AutomationRequestRow)> = Vec::new();
        if other.chunk == 1 {
            for key in keys {
                if out.contains_key(key) {
                    continue;
                }
                if let Some(request) = tx.load_request(name, &member_key(key))? {
                    found.push((vec![key.clone()], request));
                }
            }
        } else {
            let mut after: Option<String> = None;
            loop {
                let page = tx.load_requests(name, after.as_deref(), MAX_DISCOVERY_PAGE)?;
                let full = page.len() == MAX_DISCOVERY_PAGE as usize;
                after = page.last().map(|request| request.key.clone());
                for request in page {
                    let covered: Vec<String> = request_keys(&domains, &other.domain, &request)
                        .into_iter()
                        .filter(|key| wanted.contains(key.as_str()) && !out.contains_key(key))
                        .collect();
                    if !covered.is_empty() {
                        found.push((covered, request));
                    }
                }
                if !full {
                    break;
                }
            }
        }
        for (covered, request) in found {
            // A member key names its first partition: read what it ran.
            let ran = request_keys(&domains, &other.domain, &request);
            let outcome = match (request.state, &request.run, request.outcome) {
                (RequestState::Skipped, ..) => continue,
                (RequestState::Pending, ..) => Earlier::Open,
                (_, run, Some(outcome)) => of(tx, &mut ends, run.as_deref(), outcome)?,
                (_, Some(run), None) => match super::admit::run_outcome(tx, run, now_ms)? {
                    Some((outcome, _)) => of(tx, &mut ends, Some(run), outcome)?,
                    None => Earlier::Open,
                },
                (_, None, None) => Earlier::Open,
            };
            for key in covered {
                if ran.contains(&key) {
                    out.entry(key).or_insert(outcome);
                }
            }
        }
    }
    Ok(out)
}

/// Where a member run with `outcome` leaves its partitions; a failed one
/// carries when its run ended (`ends` caches it by run).
fn of<T: Tx>(
    tx: &mut T,
    ends: &mut BTreeMap<String, i64>,
    run: Option<&str>,
    outcome: RunOutcome,
) -> Result<Earlier> {
    if outcome == RunOutcome::Succeeded {
        return Ok(Earlier::Succeeded);
    }
    let ended_ms = match run {
        // A failed member without a run: nothing written since can be
        // told apart from it, so nothing is.
        None => i64::MAX,
        Some(run) => match ends.get(run) {
            Some(ended) => *ended,
            None => {
                let ended = run_ended(tx, run)?;
                ends.insert(run.to_owned(), ended);
                ended
            }
        },
    };
    Ok(Earlier::Failed { ended_ms })
}

/// When finished run `run` ended: its last attempt's end (or start), its
/// cancellation or its creation, whichever is latest; a removed run's
/// tombstone time; `i64::MAX` when neither is stored.
fn run_ended<T: Tx>(tx: &mut T, run: &str) -> Result<i64> {
    let mut ended: Option<i64> = None;
    let mut after: Option<String> = None;
    loop {
        let page = tx.load_run_page(run, after.as_deref(), MAX_DISCOVERY_PAGE)?;
        let Some(row) = &page.run else {
            break;
        };
        let mut latest = ended.unwrap_or(row.created_at_ms);
        latest = latest.max(row.cancel_requested_at_ms.unwrap_or(latest));
        for (_, attempt) in &page.tasks {
            if let Some(attempt) = attempt {
                latest = latest.max(attempt.ended_at_ms.unwrap_or(attempt.started_at_ms));
            }
        }
        ended = Some(latest);
        let full = page.tasks.len() == MAX_DISCOVERY_PAGE as usize;
        after = page.tasks.last().map(|(row, _)| row.id.task.clone());
        if !full {
            break;
        }
    }
    if let Some(ended) = ended {
        return Ok(ended);
    }
    Ok(tx
        .load_tombstone(run)?
        .map(|tombstone| tombstone.finished_at_ms)
        .unwrap_or(i64::MAX))
}

/// The partitions of `domain` a member request's run selects.
fn request_keys(domains: &Domains, domain: &str, request: &AutomationRequestRow) -> Vec<String> {
    let context: Json = serde_json::from_str(&request.context).unwrap_or(Json::Null);
    context
        .get(crate::partition::CONTEXT_FIELD)
        .and_then(|value| Selections::parse(value).ok())
        .and_then(|parsed| parsed.get(domain).cloned())
        .map(|selection| member_keys(domains, domain, &selection))
        .unwrap_or_default()
}

/// A partition campaign's coverage by slice (`rflow backfills show`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SliceCoverage {
    pub domain: String,
    /// The domain's pinned revision.
    pub revision: i64,
    pub chunk: u32,
    /// Partitions of requests that run or ran.
    pub requested: u64,
    pub pending: u64,
    pub running: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub cancelled: u64,
    /// Partitions of requests recorded skipped.
    pub skipped: u64,
    /// Partitions of succeeded members whose run recorded a value of an
    /// output, and those it recorded only as accepted empty slices.
    pub materialized: u64,
    pub empty: u64,
    /// Partitions consumed without a run, by why (the cursor's `kept`).
    pub not_run: BTreeMap<String, u64>,
}

/// The keys `selection` of a member names (a range has at most
/// [`MAX_CHUNK`] consecutive windows).
pub(crate) fn member_keys(domains: &Domains, domain: &str, selection: &Selection) -> Vec<String> {
    match (selection, domains.get(domain)) {
        (Selection::Keys(keys), _) => keys.clone(),
        (Selection::Range { first, last }, Ok(Domain::Time(time))) => {
            let mut out = vec![first.clone()];
            let mut current = first.clone();
            while current != *last && out.len() < MAX_CHUNK as usize {
                match time.next(&current) {
                    Ok((next, _)) => {
                        out.push(next.clone());
                        current = next;
                    }
                    Err(_) => break,
                }
            }
            out
        }
        // A multi range varies one time dimension (the first, when its
        // ends are equal); the other coordinates stay.
        (Selection::Range { first, last }, Ok(Domain::Multi(multi))) => {
            let (a, b) = (slices::key::split(first), slices::key::split(last));
            if a.len() != multi.dimensions.len() || b.len() != a.len() {
                return Vec::new();
            }
            let differing: Vec<usize> = (0..a.len()).filter(|at| a[*at] != b[*at]).collect();
            let index = match differing[..] {
                [] => multi
                    .dimensions
                    .iter()
                    .position(|(_, target)| matches!(domains.get(target), Ok(Domain::Time(_)))),
                [index] => Some(index),
                _ => None,
            };
            let Some(index) = index else {
                return Vec::new();
            };
            let Ok(Domain::Time(time)) = domains.get(&multi.dimensions[index].1) else {
                return Vec::new();
            };
            let mut out = Vec::new();
            let mut current = a[index].to_owned();
            loop {
                let mut parts = a.clone();
                parts[index] = current.as_str();
                out.push(slices::key::join(&parts));
                if current == b[index] || out.len() >= MAX_CHUNK as usize {
                    break;
                }
                match time.next(&current) {
                    Ok((next, _)) => current = next,
                    Err(_) => break,
                }
            }
            out
        }
        _ => Vec::new(),
    }
}

/// The coverage by slice of partition campaign `automation`.
pub(crate) fn slice_coverage<T: Tx>(
    tx: &mut T,
    automation: &str,
    campaign: &Campaign,
    kept: &BTreeMap<String, u64>,
    now_ms: i64,
) -> Result<SliceCoverage> {
    let domains = domains_at(tx, &campaign.revisions)?;
    let mut out = SliceCoverage {
        domain: campaign.domain.clone(),
        revision: campaign
            .revisions
            .get(&campaign.domain)
            .copied()
            .unwrap_or(0),
        chunk: campaign.chunk,
        not_run: kept.clone(),
        ..SliceCoverage::default()
    };
    let mut after: Option<String> = None;
    loop {
        let page = tx.load_requests(automation, after.as_deref(), MAX_DISCOVERY_PAGE)?;
        let full = page.len() == MAX_DISCOVERY_PAGE as usize;
        after = page.last().map(|request| request.key.clone());
        for request in page {
            let keys = request_keys(&domains, &campaign.domain, &request);
            if keys.is_empty() {
                continue;
            }
            let n = keys.len() as u64;
            let outcome = match (request.state, &request.run, request.outcome) {
                (RequestState::Skipped, ..) => {
                    out.skipped += n;
                    continue;
                }
                (RequestState::Pending, ..) => {
                    out.requested += n;
                    out.pending += n;
                    continue;
                }
                (_, _, Some(outcome)) => Some(outcome),
                (_, Some(run), None) => super::admit::run_outcome(tx, run, now_ms)?.map(|(o, _)| o),
                (_, None, None) => None,
            };
            out.requested += n;
            match outcome {
                None => out.running += n,
                Some(RunOutcome::Failed) => out.failed += n,
                Some(RunOutcome::Cancelled) => out.cancelled += n,
                Some(RunOutcome::Succeeded) => {
                    out.succeeded += n;
                    if let Some(run) = &request.run {
                        let (values, empty) = recorded(tx, run, &campaign.assets, &keys)?;
                        out.materialized += values;
                        out.empty += empty;
                    }
                }
            }
        }
        if !full {
            return Ok(out);
        }
    }
}

/// Of `keys`, how many `run`'s accepted successes recorded a value of one
/// of `assets`, and how many only accepted empty slices.
fn recorded<T: Tx>(
    tx: &mut T,
    run: &str,
    assets: &[String],
    keys: &[String],
) -> Result<(u64, u64)> {
    let wanted: BTreeSet<&str> = keys.iter().map(String::as_str).collect();
    let mut value: BTreeSet<String> = BTreeSet::new();
    let mut empty: BTreeSet<String> = BTreeSet::new();
    let mut after: Option<String> = None;
    loop {
        let page = tx.load_run_page(run, after.as_deref(), MAX_DISCOVERY_PAGE)?;
        let full = page.tasks.len() == MAX_DISCOVERY_PAGE as usize;
        after = page.tasks.last().map(|(row, _)| row.id.task.clone());
        for (row, attempt) in &page.tasks {
            let commit = attempt
                .as_ref()
                .and_then(|attempt| attempt.commit.as_deref());
            let (InvocationState::Succeeded, Some(commit)) = (row.state, commit) else {
                continue;
            };
            let (records, _) = tx.load_asset_records(commit)?;
            for record in records {
                let Some(key) = record.partition.as_deref() else {
                    continue;
                };
                if !assets.contains(&record.asset) || !wanted.contains(key) {
                    continue;
                }
                match record.coverage {
                    flow_store_api::partitions::Coverage::Value => {
                        value.insert(key.to_owned());
                    }
                    flow_store_api::partitions::Coverage::Empty => {
                        empty.insert(key.to_owned());
                    }
                }
            }
        }
        if !full {
            break;
        }
    }
    let empty_only = empty.difference(&value).count() as u64;
    Ok((value.len() as u64, empty_only))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_rule_runs_missing_or_stale_partitions_and_passes_work_in_progress() {
        use Status::*;
        let missing = [(Missing, Missing), (Current, Current)];
        assert_eq!(judge(Reprocess::Missing, &missing, None), None);
        assert_eq!(judge(Reprocess::Stale, &missing, None), Some("missing"));
        assert_eq!(judge(Reprocess::Stale, &[(Stale, Stale)], None), None);
        assert_eq!(
            judge(Reprocess::Missing, &[(Empty, Empty)], None),
            Some("empty")
        );
        assert_eq!(
            judge(Reprocess::Missing, &[(InProgress, Missing)], None),
            Some("in_progress")
        );
        assert_eq!(judge(Reprocess::All, &[(Current, Current)], None), None);
        assert_eq!(judge(Reprocess::Missing, &[], None), Some("unknown"));
    }

    #[test]
    fn failed_runs_a_partition_whose_newest_earlier_member_failed() {
        use Status::*;
        let current = [(Current, Current)];
        let failed = Some(Earlier::Failed { ended_ms: 10 });
        assert_eq!(judge(Reprocess::Failed, &current, failed), None);
        assert_eq!(
            judge(
                Reprocess::Failed,
                &[(Missing, Missing)],
                Some(Earlier::Succeeded)
            ),
            Some(SUCCEEDED)
        );
        assert_eq!(
            judge(Reprocess::Failed, &current, Some(Earlier::Open)),
            Some("in_progress")
        );
        assert_eq!(
            judge(Reprocess::Failed, &[(InProgress, Missing)], failed),
            Some("in_progress")
        );
        // No earlier member: the `missing` rule.
        assert_eq!(judge(Reprocess::Failed, &[(Missing, Missing)], None), None);
        assert_eq!(judge(Reprocess::Failed, &current, None), Some("current"));
        // Only `failed` reads earlier members.
        assert_eq!(judge(Reprocess::Missing, &current, failed), Some("current"));
    }

    #[test]
    fn a_failed_partition_written_since_by_every_asset_counts_as_succeeded() {
        let failed = Earlier::Failed { ended_ms: 10 };
        assert_eq!(since(failed, &[11, 12], 2), Earlier::Succeeded);
        // One asset not rewritten, or a record from before the end: it runs.
        assert_eq!(since(failed, &[11], 2), failed);
        assert_eq!(since(failed, &[11, 10], 2), failed);
        assert_eq!(since(failed, &[], 1), failed);
        assert_eq!(since(Earlier::Open, &[11], 1), Earlier::Open);
    }

    #[test]
    fn a_long_first_key_is_named_by_its_digest() {
        assert_eq!(member_key("2024-11-03"), "2024-11-03");
        let long = member_key(&"k".repeat(100));
        assert!(long.starts_with("p-") && long.len() == 18 && valid_key(&long));
        assert!(member_key("2024-11-03|us").starts_with("p-"));
    }
}
