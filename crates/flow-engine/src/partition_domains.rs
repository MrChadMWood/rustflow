//! Partition domains as deployment state (R32-M4-01, PT-05): their
//! definition documents, membership changes and reads (`rflow partitions
//! list|show|add|retire`). A project plans and applies the definitions
//! (`crate::project` with its `partitions` module); membership is
//! operational state that only [`Engine::change_membership`] (and, later,
//! completions and sensors under the same lock) changes, never a plan.
//!
//! A domain's *definition document* (`partition_domain.document`, and the
//! `document` of each `partition_domain_revision`) is the canonical JSON
//! object of its effective values by path:
//!
//! | Kind | Paths |
//! | --- | --- |
//! | `dynamic` | `kind` |
//! | `static` | `kind`, `keys` (the ordered key list) |
//! | `time` | `kind`, `grain`, `timezone`, `offset_s`, `week-start`, `day` (as [`TimeSpec`]), and the derived `calendar` (`{zone, start_utc, end_utc, intervals}`, the pinned offset table, as a schedule's) |
//! | `multi` | `kind`, `dimensions` (`[[DIMENSION, DOMAIN], ...]` in declared order) |
//!
//! Its digest is [`crate::project::values_digest`] of those values, so a
//! plan compares a stored definition with a desired one by digest, and a
//! timezone data change that moves an offset in the horizon is a definition
//! change.
//!
//! Revisions: a definition change writes a `partition_domain_revision` and
//! raises `partition_domain.revision`; a membership change raises the
//! revision and stamps its member rows with it, and writes no revision row.
//! Membership at revision R is every member row with `added_revision <= R`
//! and no `retired_revision`, or one above R, so a reader pinned to R (a
//! run's `run_partition`) keeps seeing what R had: a retired key stays a
//! member at the earlier revisions, and a reintroduced key is a new row.
//!
//! Locks: a change takes the deployment row (share), then the domain row
//! (lock 10, exclusive), and nothing after it. Reads take no lock.

use crate::project::{Value, canonical, refusal, values_digest};
use crate::*;
use flow_core::slices::{
    self, Domain, Grain, MultiDomain, StaticDomain, TimeDomain, TimeSpec, Window,
};
use flow_store_api::partitions::{
    AssetPartitionRow, DomainKind, DomainRevisionRow, DomainState, MAX_RETIRED_REASON_BYTES,
    PartitionDomainRow, PartitionMemberRow, PartitionMutation,
};
use serde_json::{Map, Value as Json};

/// A domain name no domain has.
pub const PARTITION_DOMAIN_UNKNOWN: &str = "PARTITION_DOMAIN_UNKNOWN";
/// A membership change of a retired domain.
pub const PARTITION_DOMAIN_RETIRED: &str = "PARTITION_DOMAIN_RETIRED";
/// A membership change of a domain whose keys are not operational state: a
/// static domain changes by its definition, a time domain's keys are
/// computed and a multi domain has none of its own.
pub const PARTITION_MEMBERSHIP_FIXED: &str = "PARTITION_MEMBERSHIP_FIXED";
/// A key outside the key charset, or one given twice or both added and
/// retired.
pub const PARTITION_KEY_INVALID: &str = "PARTITION_KEY_INVALID";
/// A key that was never a member: retiring it, or paging after it.
pub const PARTITION_KEY_UNKNOWN: &str = "PARTITION_KEY_UNKNOWN";
/// An asset with no partition binding.
pub const ASSET_NOT_PARTITIONED: &str = "ASSET_NOT_PARTITIONED";

/// The most keys one membership change names: a per-operation page, not a
/// domain limit (a domain gains any number of keys over many changes).
pub const MAX_MEMBERSHIP_KEYS: usize = MAX_DISCOVERY_PAGE as usize;

/// The longest domain name the store keeps.
pub const MAX_DOMAIN_NAME: usize = 63;

/// The definition document of a domain's values (see the module docs).
pub fn definition_document(values: &[Value]) -> String {
    let object: Map<String, Json> = values
        .iter()
        .map(|value| (value.path.clone(), value.value.clone()))
        .collect();
    canonical(&Json::Object(object))
}

/// The values of a stored definition document, by path, with the origin
/// `derived` and the source `stored` (a stored document keeps no
/// provenance); `None` when it is not a JSON object.
pub fn definition_values(document: &str) -> Option<Vec<Value>> {
    let parsed: Json = serde_json::from_str(document).ok()?;
    let mut values: Vec<Value> = parsed
        .as_object()?
        .iter()
        .map(|(path, value)| Value {
            path: path.clone(),
            value: value.clone(),
            origin: "derived".to_owned(),
            source: "stored".to_owned(),
        })
        .collect();
    values.sort_by(|a, b| a.path.cmp(&b.path));
    Some(values)
}

/// The digest of a definition document (that of its values).
pub fn definition_digest(document: &str) -> Option<String> {
    definition_values(document).map(|values| values_digest(&values))
}

/// The key space a definition document describes. A multi domain's
/// dimensions are named, not checked: [`slices::Domains::insert`] checks
/// them against the registered domains.
pub fn parse_definition(document: &str) -> std::result::Result<Domain, String> {
    let parsed: Json =
        serde_json::from_str(document).map_err(|_| "the definition is not JSON".to_owned())?;
    let object = parsed
        .as_object()
        .ok_or_else(|| "the definition is not an object".to_owned())?;
    let kind = object
        .get("kind")
        .and_then(Json::as_str)
        .ok_or_else(|| "the definition has no kind".to_owned())?;
    let only = |allowed: &[&str]| -> std::result::Result<(), String> {
        match object.keys().find(|key| !allowed.contains(&key.as_str())) {
            Some(extra) => Err(format!("a {kind} domain has no {extra}")),
            None => Ok(()),
        }
    };
    match kind {
        "dynamic" => {
            only(&["kind"])?;
            Ok(Domain::Dynamic)
        }
        "static" => {
            only(&["kind", "keys"])?;
            let keys = object
                .get("keys")
                .and_then(Json::as_array)
                .ok_or_else(|| "a static domain needs keys, a list".to_owned())?
                .iter()
                .map(|key| {
                    key.as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| "a static key is not text".to_owned())
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            StaticDomain::new(keys)
                .map(Domain::Static)
                .map_err(|diagnostic| diagnostic.message)
        }
        "time" => {
            only(&[
                "kind",
                "grain",
                "timezone",
                "offset_s",
                "week-start",
                "day",
                "calendar",
            ])?;
            let mut spec = object.clone();
            spec.remove("kind");
            let calendar = spec
                .remove("calendar")
                .ok_or_else(|| "a time domain needs its pinned calendar".to_owned())?;
            spec.retain(|_, value| !value.is_null());
            let spec: TimeSpec = serde_json::from_value(Json::Object(spec))
                .map_err(|error| format!("a time definition: {error}"))?;
            if calendar["zone"].as_str() != Some(spec.timezone.as_str()) {
                return Err(format!(
                    "the pinned calendar is not of timezone {}",
                    spec.timezone
                ));
            }
            let intervals = calendar["intervals"]
                .as_array()
                .ok_or_else(|| "the pinned calendar has no intervals".to_owned())?
                .iter()
                .map(|interval| {
                    let number = |index: usize| interval.get(index).and_then(Json::as_i64);
                    match (number(0), number(1), number(2)) {
                        (Some(start), Some(end), Some(offset)) => i32::try_from(offset)
                            .map(|offset| (start, end, offset))
                            .map_err(|_| "an offset is out of range".to_owned()),
                        _ => Err("a pinned interval is not [start, end, offset]".to_owned()),
                    }
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let offsets = flow_core::tick::Offsets::table(intervals).map_err(str::to_owned)?;
            TimeDomain::new(spec, offsets)
                .map(Domain::Time)
                .map_err(|diagnostic| diagnostic.message)
        }
        "multi" => {
            only(&["kind", "dimensions"])?;
            let dimensions = object
                .get("dimensions")
                .and_then(Json::as_array)
                .ok_or_else(|| "a multi domain needs dimensions, a list".to_owned())?
                .iter()
                .map(|pair| match pair.as_array().map(Vec::as_slice) {
                    Some([Json::String(name), Json::String(domain)]) => {
                        Ok((name.clone(), domain.clone()))
                    }
                    _ => Err("a dimension is not [NAME, DOMAIN]".to_owned()),
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            if !(2..=slices::domain::MAX_DIMENSIONS).contains(&dimensions.len()) {
                return Err(format!(
                    "a multi domain has 2 to {} dimensions",
                    slices::domain::MAX_DIMENSIONS
                ));
            }
            Ok(Domain::Multi(MultiDomain { dimensions }))
        }
        other => Err(format!("unknown domain kind {other}")),
    }
}

/// The store kind of a definition's `kind`.
pub fn domain_kind(domain: &Domain) -> DomainKind {
    match domain {
        Domain::Time(_) => DomainKind::Time,
        Domain::Static(_) => DomainKind::Static,
        Domain::Dynamic => DomainKind::Dynamic,
        Domain::Multi(_) => DomainKind::Multi,
    }
}

/// What one membership change did, key by key, and the domain after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MembershipChanged {
    /// The domain row after the change (unchanged when nothing changed).
    pub domain: PartitionDomainRow,
    /// Keys that were never members, now members.
    pub added: Vec<String>,
    /// Retired keys, members again as new rows.
    pub reintroduced: Vec<String>,
    /// Members that are now retired.
    pub retired: Vec<String>,
    /// Keys already as asked: added and live, or retired and not live.
    pub unchanged: Vec<String>,
}

impl MembershipChanged {
    /// Whether the change wrote anything (and raised the revision).
    pub fn changed(&self) -> bool {
        !(self.added.is_empty() && self.reintroduced.is_empty() && self.retired.is_empty())
    }
}

fn key_refusal(code: &'static str, message: String) -> Error {
    refusal(code, message)
}

/// The mutations of one membership change of the locked domain `row`,
/// read under the caller's transaction (which holds lock 10 on `row`):
/// one new revision for the whole change when anything changes, a new
/// member row for each added or reintroduced key (a reintroduced key keeps
/// its first ordinal; a new key takes the next one), and a retirement of
/// each retired member's live row. Keys already as asked are unchanged, so
/// a repeated change writes nothing. `source` names who changed it
/// (`operator`, `completion`, `sensor:NAME`).
pub(crate) fn membership_mutations<T: Tx>(
    tx: &mut T,
    row: &PartitionDomainRow,
    add: &[String],
    retire: &[String],
    source: &str,
    reason: Option<&str>,
    now_ms: i64,
) -> Result<(Vec<Mutation>, MembershipChanged)> {
    if row.state == DomainState::Retired {
        return Err(refusal(
            PARTITION_DOMAIN_RETIRED,
            format!(
                "partition domain {} is retired: its membership no longer changes \
                 (declaring it again in the project and applying reactivates it)",
                row.name
            ),
        ));
    }
    if row.kind != DomainKind::Dynamic {
        let why = match row.kind {
            DomainKind::Static => {
                "a static domain's keys change only by its definition \
                                   (edit partitions.NAME.keys in the project file and apply it)"
            }
            DomainKind::Time => "a time domain's keys are computed from its calendar",
            _ => "a multi domain has no keys of its own; change the domains of its dimensions",
        };
        return Err(refusal(
            PARTITION_MEMBERSHIP_FIXED,
            format!(
                "partition domain {} is {}: {why}",
                row.name,
                row.kind.as_str()
            ),
        ));
    }
    if reason.is_some_and(|reason| {
        reason.is_empty() || reason.len() > MAX_RETIRED_REASON_BYTES || retire.is_empty()
    }) {
        return Err(key_refusal(
            PARTITION_KEY_INVALID,
            format!(
                "a retirement reason is 1 to {MAX_RETIRED_REASON_BYTES} bytes and needs a key \
                 to retire"
            ),
        ));
    }
    if add.len() + retire.len() > MAX_MEMBERSHIP_KEYS {
        return Err(key_refusal(
            PARTITION_KEY_INVALID,
            format!("one change names at most {MAX_MEMBERSHIP_KEYS} keys; change the rest next"),
        ));
    }
    let mut seen = std::collections::BTreeSet::new();
    for key in add.iter().chain(retire) {
        if !slices::key::valid_key(key) {
            return Err(key_refusal(
                PARTITION_KEY_INVALID,
                format!(
                    "{key:?} is not a partition key: 1 to {} bytes of letters, digits, \
                     _, ., : and -",
                    slices::key::MAX_KEY_BYTES
                ),
            ));
        }
        if !seen.insert(key.as_str()) {
            return Err(key_refusal(
                PARTITION_KEY_INVALID,
                format!("key {key} is named twice in one change"),
            ));
        }
    }
    let revision = row.revision + 1;
    let mut next_ordinal = None;
    let mut mutations = Vec::new();
    let mut outcome = MembershipChanged {
        domain: row.clone(),
        added: Vec::new(),
        reintroduced: Vec::new(),
        retired: Vec::new(),
        unchanged: Vec::new(),
    };
    for key in add {
        let newest = tx.load_partition_member(&row.name, key)?;
        let ordinal = match &newest {
            Some(member) if member.retired_revision.is_none() => {
                outcome.unchanged.push(key.clone());
                continue;
            }
            Some(member) => {
                outcome.reintroduced.push(key.clone());
                member.ordinal
            }
            None => {
                let ordinal = match next_ordinal {
                    Some(ordinal) => ordinal,
                    None => tx
                        .load_partition_max_ordinal(&row.name)?
                        .map_or(0, |max| max + 1),
                };
                next_ordinal = Some(ordinal + 1);
                outcome.added.push(key.clone());
                ordinal
            }
        };
        mutations.push(Mutation::Partitions(PartitionMutation::InsertMember(
            PartitionMemberRow {
                domain: row.name.clone(),
                key: key.clone(),
                added_revision: revision,
                ordinal,
                added_at_ms: now_ms,
                source: source.to_owned(),
                retired_revision: None,
                retired_at_ms: None,
                retired_reason: None,
            },
        )));
    }
    for key in retire {
        match tx.load_partition_member(&row.name, key)? {
            Some(member) if member.retired_revision.is_none() => {
                outcome.retired.push(key.clone());
                mutations.push(Mutation::Partitions(PartitionMutation::RetireMember {
                    domain: row.name.clone(),
                    key: key.clone(),
                    added_revision: member.added_revision,
                    retired_revision: revision,
                    retired_at_ms: now_ms,
                    reason: reason.map(str::to_owned),
                }));
            }
            Some(_) => outcome.unchanged.push(key.clone()),
            None => {
                return Err(key_refusal(
                    PARTITION_KEY_UNKNOWN,
                    format!(
                        "key {key} was never a member of partition domain {}",
                        row.name
                    ),
                ));
            }
        }
    }
    if outcome.changed() {
        let after = PartitionDomainRow {
            revision,
            changed_at_ms: now_ms,
            ..row.clone()
        };
        mutations.push(Mutation::Partitions(PartitionMutation::PutDomain {
            expect_revision: Some(row.revision),
            row: after.clone(),
        }));
        outcome.domain = after;
    }
    Ok((mutations, outcome))
}

/// The keys a domain view lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DomainKeys {
    /// A static or dynamic domain's members at the view's revision, by
    /// ordinal.
    Members(Vec<PartitionMemberRow>),
    /// A time domain's partitions whose windows ended at the read's
    /// database time, oldest first.
    Windows(Vec<(String, Window)>),
    /// A multi domain lists no keys of its own.
    None,
}

/// One domain at one revision, as `rflow partitions list|show` read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainView {
    pub row: PartitionDomainRow,
    /// The revision read: the current one unless one was asked for.
    pub revision: i64,
    /// The definition in force at that revision.
    pub definition: DomainRevisionRow,
    /// A page of its keys at that revision.
    pub keys: DomainKeys,
    /// The key to page after for more, when the page is full.
    pub next_after: Option<String>,
    /// The asset binding the view was asked through (`--asset`).
    pub asset: Option<AssetPartitionRow>,
    /// The database time of the read.
    pub now_ms: i64,
}

fn unknown_domain(name: &str) -> Error {
    refusal(
        PARTITION_DOMAIN_UNKNOWN,
        format!("no partition domain {name} in this deployment"),
    )
}

/// A page of time partitions and the key to page after for more.
type WindowPage = (Vec<(String, Window)>, Option<String>);

/// Up to `limit` closed time partitions after `after`, or the latest
/// `limit` closed ones; with the key to page after when the page is full.
fn closed_windows(
    domain: &TimeDomain,
    after: Option<&str>,
    limit: usize,
    now_s: i64,
) -> std::result::Result<WindowPage, slices::Error> {
    let mut out = Vec::new();
    match after {
        Some(after) => {
            let mut key = after.to_owned();
            domain.window(&key)?;
            while out.len() < limit {
                match domain.next(&key) {
                    Ok((next, window)) if window.end_s <= now_s => {
                        key = next.clone();
                        out.push((next, window));
                    }
                    Ok(_) => break,
                    Err(error) if error.code() == Some(slices::Code::Horizon) => break,
                    Err(error) => return Err(error),
                }
            }
            let more = out.len() == limit;
            let next_after = more
                .then(|| out.last().map(|(key, _)| key.clone()))
                .flatten();
            Ok((out, next_after))
        }
        None => {
            let (mut key, mut window) = match domain.containing(now_s) {
                Ok(found) => found,
                // Past the pinned horizon: nothing closed can be named
                // without guessing.
                Err(error) if error.code() == Some(slices::Code::Horizon) => {
                    return Ok((out, None));
                }
                Err(error) => return Err(error),
            };
            while out.len() < limit {
                if window.end_s <= now_s {
                    out.push((key.clone(), window));
                }
                match domain.previous(&key) {
                    Ok((previous, earlier)) => {
                        key = previous;
                        window = earlier;
                    }
                    Err(error) if error.code() == Some(slices::Code::Horizon) => break,
                    Err(error) => return Err(error),
                }
            }
            out.reverse();
            Ok((out, None))
        }
    }
}

impl<S: Store> Engine<S> {
    /// Add and retire keys of the dynamic domain `domain` in one
    /// transaction (S10): a retired key leaves every later revision and
    /// stays a member at the earlier ones, and adding it again reintroduces
    /// it as a new member row. Keys already as asked are unchanged, so a
    /// repeated command replays without writing. `source` is recorded on
    /// added rows (`operator` for `rflow partitions add`), and `reason` (at
    /// most [`MAX_RETIRED_REASON_BYTES`], `rflow partitions retire --reason`)
    /// on each row it retires as `retired_reason`.
    pub fn change_membership(
        &mut self,
        domain: &str,
        add: &[String],
        retire: &[String],
        source: &str,
        reason: Option<&str>,
    ) -> Result<MembershipChanged> {
        require(valid_key(domain) && valid_key(source))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let row = tx
            .load_partition_domain(domain)?
            .ok_or_else(|| unknown_domain(domain))?;
        let (mutations, outcome) =
            membership_mutations(&mut tx, &row, add, retire, source, reason, now_ms)?;
        if mutations.is_empty() {
            return Ok(outcome);
        }
        tx.apply(mutations)?;
        committed(tx)?;
        Ok(outcome)
    }

    /// Up to `limit` domains with name greater than `after`, by name, from
    /// one read.
    pub fn list_partition_domains(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<PartitionDomainRow>> {
        require(after.is_none_or(valid_key) && (1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let mut tx = self.store.begin(Intent::Read)?;
        Ok(tx.load_partition_domains(after, limit)?)
    }

    /// The asset binding of `asset`, or `None`.
    pub fn asset_partition(&mut self, asset: &str) -> Result<Option<AssetPartitionRow>> {
        require(slices::key::valid_key(asset))?;
        let mut tx = self.store.begin(Intent::Read)?;
        Ok(tx.load_asset_partition(asset)?)
    }

    /// Domain `name` (or the domain `asset` is bound to) at `revision`
    /// (default: its current one) with up to `limit` of its keys after key
    /// `after`, from one read; `None` when there is no domain of that name.
    /// A time domain lists its partitions closed at the read's database
    /// time: the latest `limit`, or the next ones after `after`.
    pub fn show_partition_domain(
        &mut self,
        name: Option<&str>,
        asset: Option<&str>,
        revision: Option<i64>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Option<DomainView>> {
        require(
            name.is_none_or(valid_key)
                && asset.is_none_or(slices::key::valid_key)
                && name.is_some() != asset.is_some()
                && after.is_none_or(slices::key::valid_key)
                && (1..=MAX_DISCOVERY_PAGE).contains(&limit),
        )?;
        let mut tx = self.store.begin(Intent::Read)?;
        let (_, now_ms) = tx.load_deployment()?;
        let binding = match asset {
            Some(asset) => Some(tx.load_asset_partition(asset)?.ok_or_else(|| {
                refusal(
                    ASSET_NOT_PARTITIONED,
                    format!("asset {asset} is bound to no partition domain"),
                )
            })?),
            None => None,
        };
        let name = binding
            .as_ref()
            .map_or_else(|| name.unwrap_or_default(), |row| row.domain.as_str())
            .to_owned();
        let Some(row) = tx.load_partition_domain(&name)? else {
            return Ok(None);
        };
        let revision = revision.unwrap_or(row.revision);
        if !(1..=row.revision).contains(&revision) {
            return Err(refusal(
                "PARTITION_REVISION_UNKNOWN",
                format!(
                    "partition domain {name} has revisions 1 to {}; {revision} is not one",
                    row.revision
                ),
            ));
        }
        let definition = tx
            .load_partition_domain_revision(&name, revision)?
            .ok_or_else(|| {
                StoreError::Corrupt(format!("no definition of domain {name} at {revision}"))
            })?;
        let (keys, next_after) = match row.kind {
            DomainKind::Static | DomainKind::Dynamic => {
                let after_ordinal = match after {
                    None => None,
                    Some(key) => Some(
                        tx.load_partition_member(&name, key)?
                            .ok_or_else(|| {
                                refusal(
                                    PARTITION_KEY_UNKNOWN,
                                    format!("key {key} was never a member of domain {name}"),
                                )
                            })?
                            .ordinal,
                    ),
                };
                let members = tx.load_partition_members(&name, revision, after_ordinal, limit)?;
                let next = (members.len() == limit as usize)
                    .then(|| members.last().map(|member| member.key.clone()))
                    .flatten();
                (DomainKeys::Members(members), next)
            }
            DomainKind::Time => {
                let domain = match parse_definition(&definition.document)
                    .map_err(|why| StoreError::Corrupt(format!("domain {name}: {why}")))?
                {
                    Domain::Time(domain) => domain,
                    _ => {
                        return Err(StoreError::Corrupt(format!(
                            "domain {name} is not a time definition"
                        ))
                        .into());
                    }
                };
                let (windows, next) =
                    closed_windows(&domain, after, limit as usize, now_ms.div_euclid(1000))
                        .map_err(|error| {
                            refusal(
                                error
                                    .code()
                                    .map_or(PARTITION_KEY_INVALID, slices::Code::as_str),
                                error.to_string(),
                            )
                        })?;
                (DomainKeys::Windows(windows), next)
            }
            _ => (DomainKeys::None, None),
        };
        Ok(Some(DomainView {
            row,
            revision,
            definition,
            keys,
            next_after,
            asset: binding,
            now_ms,
        }))
    }
}

/// The grain names a time definition accepts, for messages.
pub fn grain_names() -> [&'static str; 4] {
    [Grain::Hour, Grain::Day, Grain::Week, Grain::Month].map(Grain::as_str)
}
