//! Domains, the membership input, asset extents and slice states.

use super::{
    diagnostic::{Code, Diagnostic, Error, fail},
    key,
    selection::Selections,
    time::{TimeDomain, Window},
};
use std::collections::{BTreeMap, BTreeSet};

/// The most keys of one static definition.
pub const MAX_STATIC_KEYS: usize = 4096;

/// The most dimensions of one multi domain.
pub const MAX_DIMENSIONS: usize = 8;

/// A static domain: an ordered key list; a key's ordinal is its position.
/// Changing it is a new definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaticDomain {
    keys: Vec<String>,
    ordinals: BTreeMap<String, i64>,
}

impl StaticDomain {
    pub fn new(keys: Vec<String>) -> Result<Self, Diagnostic> {
        if keys.is_empty() || keys.len() > MAX_STATIC_KEYS {
            return Err(Diagnostic::new(
                Code::DomainInvalid,
                format!("a static domain has 1 to {MAX_STATIC_KEYS} keys"),
            ));
        }
        let mut ordinals = BTreeMap::new();
        for (ordinal, text) in keys.iter().enumerate() {
            if !key::valid_key(text) {
                return Err(Diagnostic::new(
                    Code::DomainInvalid,
                    format!("{text:?} is not a valid partition key"),
                ));
            }
            if ordinals.insert(text.clone(), ordinal as i64).is_some() {
                return Err(Diagnostic::new(
                    Code::DomainInvalid,
                    format!("static key {text} is listed twice"),
                ));
            }
        }
        Ok(Self { keys, ordinals })
    }

    pub fn keys(&self) -> &[String] {
        &self.keys
    }

    pub fn ordinal(&self, key: &str) -> Option<i64> {
        self.ordinals.get(key).copied()
    }
}

/// A multi domain: named dimensions in declared order, each naming a
/// registered non-multi domain. It has no members of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultiDomain {
    /// `(dimension name, domain name)`.
    pub dimensions: Vec<(String, String)>,
}

/// A domain's key space.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Domain {
    Time(TimeDomain),
    Static(StaticDomain),
    /// Members come from [`Membership`] only.
    Dynamic,
    Multi(MultiDomain),
}

impl Domain {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Time(_) => "time",
            Self::Static(_) => "static",
            Self::Dynamic => "dynamic",
            Self::Multi(_) => "multi",
        }
    }
}

/// The registered domains of one plan or deployment, by name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Domains {
    domains: BTreeMap<String, Domain>,
}

impl Domains {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a domain. A multi domain's dimensions must already be
    /// registered and not multi themselves.
    pub fn insert(&mut self, name: &str, domain: Domain) -> Result<(), Diagnostic> {
        if !key::valid_key(name) {
            return Err(Diagnostic::new(
                Code::DomainInvalid,
                format!("{name:?} is not a valid domain name"),
            ));
        }
        if let Domain::Multi(multi) = &domain {
            if !(2..=MAX_DIMENSIONS).contains(&multi.dimensions.len()) {
                return Err(Diagnostic::new(
                    Code::DomainInvalid,
                    format!("a multi domain has 2 to {MAX_DIMENSIONS} dimensions"),
                ));
            }
            let mut names = BTreeSet::new();
            for (dimension, target) in &multi.dimensions {
                if !key::valid_key(dimension) || !names.insert(dimension) {
                    return Err(Diagnostic::new(
                        Code::DomainInvalid,
                        format!("dimension {dimension:?} of {name} is invalid or repeated"),
                    ));
                }
                match self.domains.get(target) {
                    None => {
                        return Err(Diagnostic::new(
                            Code::DomainUnknown,
                            format!(
                                "dimension {dimension} of {name} names unknown domain {target}"
                            ),
                        ));
                    }
                    Some(Domain::Multi(_)) => {
                        return Err(Diagnostic::new(
                            Code::DomainInvalid,
                            format!("dimension {dimension} of {name} is itself multi"),
                        ));
                    }
                    Some(_) => (),
                }
            }
        }
        self.domains.insert(name.to_owned(), domain);
        Ok(())
    }

    pub fn get(&self, name: &str) -> Result<&Domain, Error> {
        match self.domains.get(name) {
            Some(domain) => Ok(domain),
            None => fail(
                Code::DomainUnknown,
                format!("unknown partition domain {name}"),
            ),
        }
    }

    /// Whether two named domains have equal key spaces (identity applies).
    /// Dynamic domains are equal only by name.
    pub fn same_key_space(&self, a: &str, b: &str) -> Result<bool, Error> {
        if a == b {
            self.get(a)?;
            return Ok(true);
        }
        Ok(match (self.get(a)?, self.get(b)?) {
            (Domain::Time(x), Domain::Time(y)) => x.same_key_space(y),
            (Domain::Static(x), Domain::Static(y)) => x.keys == y.keys,
            (Domain::Multi(x), Domain::Multi(y)) => {
                x.dimensions.len() == y.dimensions.len()
                    && x.dimensions
                        .iter()
                        .zip(&y.dimensions)
                        .try_fold(true, |all, ((_, p), (_, q))| {
                            Ok::<_, Error>(all && self.same_key_space(p, q)?)
                        })?
            }
            _ => false,
        })
    }

    /// Check `key` is shaped as a key of `domain` (for time: a real
    /// partition within the horizon). Membership is not consulted.
    pub fn check_key(&self, domain: &str, text: &str) -> Result<(), Error> {
        match self.get(domain)? {
            Domain::Time(time) => time.window(text).map(|_| ()),
            Domain::Static(fixed) if fixed.ordinal(text).is_some() => Ok(()),
            Domain::Static(_) => fail(
                Code::KeyInvalid,
                format!("{text:?} is not a key of static domain {domain}"),
            ),
            Domain::Dynamic if key::valid_key(text) => Ok(()),
            Domain::Dynamic => fail(
                Code::KeyInvalid,
                format!("{text:?} is not a valid partition key"),
            ),
            Domain::Multi(multi) => {
                let parts = key::split(text);
                if parts.len() != multi.dimensions.len() || text.len() > key::MAX_KEY_BYTES {
                    return fail(
                        Code::KeyInvalid,
                        format!(
                            "{text:?} is not a coordinate of the {} dimensions of {domain}",
                            multi.dimensions.len()
                        ),
                    );
                }
                for (part, (_, target)) in parts.iter().zip(&multi.dimensions) {
                    self.check_key(target, part)?;
                }
                Ok(())
            }
        }
    }

    /// The order key of a slice (`materialization.order_key`): the window
    /// start for time, the ordinal for static and dynamic members, `0` for
    /// multi. `None` for a dynamic key that is not a member.
    pub fn order_key(
        &self,
        domain: &str,
        text: &str,
        membership: &dyn Membership,
    ) -> Result<Option<i64>, Error> {
        match self.get(domain)? {
            Domain::Time(time) => Ok(Some(time.window(text)?.start_s)),
            Domain::Static(fixed) => Ok(fixed.ordinal(text)),
            Domain::Dynamic => membership.ordinal(domain, text).map_err(Error::Membership),
            Domain::Multi(_) => Ok(Some(0)),
        }
    }
}

/// Dynamic membership at a pinned revision, answered by the caller (the
/// engine reads `partition_member` rows filtered by the revision). Errors
/// are passed through as [`Error::Membership`].
pub trait Membership {
    /// The member's ordinal, or `None` when `key` is not a member.
    fn ordinal(&self, domain: &str, key: &str) -> Result<Option<i64>, String>;
    /// Members with ordinal above `after`, ascending, at most `limit`.
    fn after(
        &self,
        domain: &str,
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(String, i64)>, String>;
    /// The last `count` members, ascending.
    fn last(&self, domain: &str, count: usize) -> Result<Vec<(String, i64)>, String>;
}

/// An in-memory [`Membership`]: `(key, ordinal)` per dynamic domain.
#[derive(Debug, Clone, Default)]
pub struct Members {
    by_domain: BTreeMap<String, BTreeMap<i64, String>>,
}

impl Members {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with(mut self, domain: &str, members: &[(&str, i64)]) -> Self {
        let rows = self.by_domain.entry(domain.to_owned()).or_default();
        for (key, ordinal) in members {
            rows.insert(*ordinal, (*key).to_owned());
        }
        self
    }
}

impl Membership for Members {
    fn ordinal(&self, domain: &str, key: &str) -> Result<Option<i64>, String> {
        Ok(self.by_domain.get(domain).and_then(|rows| {
            rows.iter()
                .find_map(|(ordinal, member)| (member == key).then_some(*ordinal))
        }))
    }

    fn after(
        &self,
        domain: &str,
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(String, i64)>, String> {
        let Some(rows) = self.by_domain.get(domain) else {
            return Ok(Vec::new());
        };
        let from = after.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        Ok(rows
            .range((from, std::ops::Bound::Unbounded))
            .take(limit)
            .map(|(ordinal, key)| (key.clone(), *ordinal))
            .collect())
    }

    fn last(&self, domain: &str, count: usize) -> Result<Vec<(String, i64)>, String> {
        let Some(rows) = self.by_domain.get(domain) else {
            return Ok(Vec::new());
        };
        let mut out: Vec<_> = rows
            .iter()
            .rev()
            .take(count)
            .map(|(ordinal, key)| (key.clone(), *ordinal))
            .collect();
        out.reverse();
        Ok(out)
    }
}

/// What an evaluation is pinned to: the cut instant (time partitions are
/// members once their window has ended at it), dynamic membership at the
/// run's pinned revisions, and the run's selection.
pub struct Pinned<'a> {
    pub cut_s: i64,
    pub membership: &'a dyn Membership,
    pub selections: &'a Selections,
}

/// An asset's extent in its domain (`asset_partition.document`). The domain
/// is the key space; the extent says which keys the asset has.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Extent {
    /// Time only: a partition is in range when its window starts at or
    /// after this instant (the frontends lower `start="2024-01-01"`).
    pub start_s: Option<i64>,
    /// Time only: in range when the window ends at or before this instant.
    pub end_s: Option<i64>,
    /// Keys (full coordinates for multi) outside the extent.
    pub exclude: BTreeSet<String>,
    /// Time partitions whose window has started but not ended are members.
    pub include_open: bool,
}

impl Extent {
    fn in_window(&self, window: Window) -> bool {
        self.start_s.is_none_or(|start| window.start_s >= start)
            && self.end_s.is_none_or(|end| window.end_s <= end)
    }
}

/// A mapped or selected slice's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SliceState {
    /// A member of the domain within the asset's extent.
    Required,
    /// Required but not a member at the pin: a retired dynamic key, or a
    /// time partition whose window has not ended at the cut.
    Nonexistent,
    /// Outside the asset's extent: no dependency by policy.
    OutOfRange,
}

impl SliceState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Required => "required",
            Self::Nonexistent => "nonexistent",
            Self::OutOfRange => "out_of_range",
        }
    }
}

/// A slice key with its state. `key` is `""` for the whole asset.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Slice {
    pub key: String,
    pub state: SliceState,
}

impl Domains {
    /// The state of `key` of `domain` against an asset's extent and the
    /// pin. The key must already be a key of the domain.
    pub fn state(
        &self,
        domain: &str,
        text: &str,
        extent: &Extent,
        pinned: &Pinned<'_>,
    ) -> Result<SliceState, Error> {
        if extent.exclude.contains(text) {
            return Ok(SliceState::OutOfRange);
        }
        match self.get(domain)? {
            Domain::Time(time) => {
                let window = time.window(text)?;
                Ok(time_state(window, extent, pinned.cut_s))
            }
            Domain::Static(fixed) => Ok(if fixed.ordinal(text).is_some() {
                SliceState::Required
            } else {
                SliceState::Nonexistent
            }),
            Domain::Dynamic => {
                let member = pinned
                    .membership
                    .ordinal(domain, text)
                    .map_err(Error::Membership)?;
                Ok(if member.is_some() {
                    SliceState::Required
                } else {
                    SliceState::Nonexistent
                })
            }
            Domain::Multi(multi) => {
                let dimension_extent = Extent {
                    include_open: extent.include_open,
                    start_s: extent.start_s,
                    end_s: extent.end_s,
                    exclude: BTreeSet::new(),
                };
                let mut worst = SliceState::Required;
                for (part, (_, target)) in key::split(text).iter().zip(&multi.dimensions) {
                    let state = match self.get(target)? {
                        Domain::Time(_) => self.state(target, part, &dimension_extent, pinned)?,
                        _ => self.state(target, part, &Extent::default(), pinned)?,
                    };
                    worst = worst.max(state);
                }
                Ok(worst)
            }
        }
    }
}

pub(crate) fn time_state(window: Window, extent: &Extent, cut_s: i64) -> SliceState {
    if !extent.in_window(window) {
        SliceState::OutOfRange
    } else if window.end_s <= cut_s || (extent.include_open && window.start_s <= cut_s) {
        SliceState::Required
    } else {
        SliceState::Nonexistent
    }
}

/// One asset's binding as a frontend declared it.
#[derive(Debug, Clone, Copy)]
pub struct Binding<'a> {
    pub asset: &'a str,
    pub domain: &'a str,
    pub extent: &'a Extent,
    /// Where it was declared, for the message (file and line, flow).
    pub source: &'a str,
}

/// `ASSET_PARTITION_CONFLICT` for every asset bound to two domains or
/// extents, naming both sources. One diagnostic per conflicting pair with
/// the first declaration.
pub fn check_bindings(bindings: &[Binding<'_>]) -> Vec<Diagnostic> {
    let mut first: BTreeMap<&str, &Binding<'_>> = BTreeMap::new();
    let mut out = Vec::new();
    for binding in bindings {
        match first.get(binding.asset) {
            None => {
                first.insert(binding.asset, binding);
            }
            Some(earlier)
                if earlier.domain != binding.domain || earlier.extent != binding.extent =>
            {
                out.push(Diagnostic::new(
                    Code::AssetPartitionConflict,
                    format!(
                        "asset {} is bound to domain {} at {} and to domain {} at {}{}",
                        binding.asset,
                        earlier.domain,
                        earlier.source,
                        binding.domain,
                        binding.source,
                        if earlier.domain == binding.domain {
                            " with a different extent"
                        } else {
                            ""
                        }
                    ),
                ));
            }
            Some(_) => (),
        }
    }
    out
}
