//! Port mappings: from a task's downstream keys (its output slices) to the
//! upstream slices one input port requires.
//!
//! | Mapping | Meaning |
//! | --- | --- |
//! | `identity` | the same key; equal key spaces only |
//! | `window(offset, span)` | every upstream window intersecting the downstream windows `offset - span + 1 ..= offset` partitions from the key (downstream units) |
//! | `static` | a many-to-many relation of at most [`MAX_STATIC_PAIRS`] pairs; a key with no entry is unresolved, never empty |
//! | `all` | every upstream member at the pin |
//! | `latest(n)` | the last `n` upstream members at the pin |
//! | `multi` | per upstream dimension: matched from a downstream dimension by a mapping, or `all`; unused downstream dimensions are projected away |
//! | `whole` | an unpartitioned side |
//!
//! Results are distinct, in key byte order (time order for time domains),
//! each with its [`SliceState`]. More than `limit` slices is
//! [`Code::SelectionTooLarge`]; nothing is truncated silently.

use super::{
    diagnostic::{Code, Error, fail},
    domain::{Domain, Domains, Extent, Pinned, Slice, SliceState, time_state},
    key,
    selection::{all_members, page},
    time::{Grain, MAX_WINDOW_STEPS, TimeDomain, Window},
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// The most `(downstream, upstream)` pairs of one static relation.
pub const MAX_STATIC_PAIRS: usize = 1024;

/// A static relation: downstream key to its upstream keys.
pub type StaticRelation = BTreeMap<String, Vec<String>>;

/// A port mapping.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Mapping {
    Identity,
    Window {
        #[serde(default)]
        offset: i64,
        #[serde(default = "default_span")]
        span: i64,
    },
    Static {
        relation: StaticRelation,
    },
    All,
    Latest {
        n: u32,
    },
    /// Keyed by upstream dimension name. A non-multi side is one dimension
    /// named after its domain.
    Multi {
        dimensions: BTreeMap<String, DimensionSource>,
    },
    Whole,
}

fn default_span() -> i64 {
    1
}

/// Where one upstream dimension's keys come from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DimensionSource {
    /// From downstream dimension `from` by `mapping` (not multi or whole).
    Match { from: String, mapping: Box<Mapping> },
    /// Broadcast: every member of the upstream dimension.
    All,
}

impl Mapping {
    pub fn window(offset: i64, span: i64) -> Self {
        Self::Window { offset, span }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::Identity => "identity",
            Self::Window { .. } => "window",
            Self::Static { .. } => "static",
            Self::All => "all",
            Self::Latest { .. } => "latest",
            Self::Multi { .. } => "multi",
            Self::Whole => "whole",
        }
    }
}

fn incompatible<T>(message: impl Into<String>) -> Result<T, Error> {
    fail(Code::MappingIncompatible, message)
}

/// `(dimension name, domain name)` of a side.
fn dimensions(domains: &Domains, domain: &str) -> Result<Vec<(String, String)>, Error> {
    Ok(match domains.get(domain)? {
        Domain::Multi(multi) => multi.dimensions.clone(),
        _ => vec![(domain.to_owned(), domain.to_owned())],
    })
}

fn time<'a>(domains: &'a Domains, domain: &str) -> Result<Option<&'a TimeDomain>, Error> {
    Ok(match domains.get(domain)? {
        Domain::Time(time) => Some(time),
        _ => None,
    })
}

/// The mapping a port gets when none is declared: whole for an
/// unpartitioned side, identity for equal key spaces, `window()` between
/// time domains, matched dimensions for multi. Anything else must be
/// declared ([`Code::MappingUnresolved`]); an upstream dimension with no
/// match is [`Code::BroadcastRequired`].
pub fn infer(domains: &Domains, down: Option<&str>, up: Option<&str>) -> Result<Mapping, Error> {
    let (Some(down), Some(up)) = (down, up) else {
        return Ok(Mapping::Whole);
    };
    if domains.same_key_space(down, up)? {
        return Ok(Mapping::Identity);
    }
    let (down_domain, up_domain) = (domains.get(down)?, domains.get(up)?);
    match (down_domain, up_domain) {
        (Domain::Time(_), Domain::Time(_)) => Ok(Mapping::window(0, 1)),
        (_, Domain::Multi(_)) | (Domain::Multi(_), _) => {
            let down_dims = dimensions(domains, down)?;
            let mut out = BTreeMap::new();
            for (name, target) in dimensions(domains, up)? {
                let mut matches = Vec::new();
                for (from, source) in &down_dims {
                    let named = matches!(up_domain, Domain::Multi(_))
                        && matches!(down_domain, Domain::Multi(_));
                    if (!named || *from == name) && domains.same_key_space(source, &target)? {
                        matches.push(from.clone());
                    }
                }
                match &matches[..] {
                    [from] => {
                        out.insert(
                            name,
                            DimensionSource::Match {
                                from: from.clone(),
                                mapping: Box::new(Mapping::Identity),
                            },
                        );
                    }
                    [] if matches!(up_domain, Domain::Multi(_)) => {
                        return fail(
                            Code::BroadcastRequired,
                            format!(
                                "dimension {name} of {up} has no match in {down}; declare it, or all() to broadcast"
                            ),
                        );
                    }
                    _ => {
                        return fail(
                            Code::MappingUnresolved,
                            format!(
                                "no single dimension of {down} matches {up}; declare a mapping"
                            ),
                        );
                    }
                }
            }
            Ok(Mapping::Multi { dimensions: out })
        }
        _ => fail(
            Code::MappingUnresolved,
            format!(
                "no mapping from {} domain {down} to {} domain {up} is inferred; declare static, all or latest",
                down_domain.kind(),
                up_domain.kind()
            ),
        ),
    }
}

/// Check `mapping` fits a port from downstream domain `down` (`None`: the
/// task has no partitioned output) to upstream domain `up` (`None`: an
/// unpartitioned asset), before anything is written.
pub fn validate(
    domains: &Domains,
    mapping: &Mapping,
    down: Option<&str>,
    up: Option<&str>,
) -> Result<(), Error> {
    if let Some(down) = down {
        domains.get(down)?;
    }
    let Some(up) = up else {
        return match mapping {
            Mapping::Whole => Ok(()),
            _ => incompatible(format!(
                "the upstream asset is unpartitioned; {} needs partitions",
                mapping.kind()
            )),
        };
    };
    let up_domain = domains.get(up)?;
    match (mapping, down) {
        (Mapping::Whole, None) | (Mapping::All | Mapping::Latest { .. }, _) => (),
        (Mapping::Whole, Some(_)) => {
            return incompatible("whole is for an unpartitioned side");
        }
        (_, None) => {
            return incompatible(format!(
                "{} needs a partitioned output to map from",
                mapping.kind()
            ));
        }
        _ => (),
    }
    match mapping {
        Mapping::Whole => Ok(()),
        Mapping::Identity => {
            let down = down.unwrap_or_default();
            if domains.same_key_space(down, up)? {
                Ok(())
            } else {
                incompatible(format!(
                    "identity needs equal key spaces; {down} and {up} differ"
                ))
            }
        }
        Mapping::Window { offset, span } => {
            let down = down.unwrap_or_default();
            if time(domains, down)?.is_none() || time(domains, up)?.is_none() {
                return incompatible(format!(
                    "window maps time domains; {down} or {up} is not one"
                ));
            }
            if !(1..=MAX_WINDOW_STEPS).contains(span) || offset.abs() > MAX_WINDOW_STEPS {
                return incompatible(format!(
                    "window needs 1 <= span <= {MAX_WINDOW_STEPS} and |offset| <= {MAX_WINDOW_STEPS}"
                ));
            }
            Ok(())
        }
        Mapping::Static { relation } => {
            let down = down.unwrap_or_default();
            let pairs: usize = relation.values().map(Vec::len).sum();
            if relation.is_empty() || pairs > MAX_STATIC_PAIRS {
                return incompatible(format!(
                    "a static relation has 1 to {MAX_STATIC_PAIRS} pairs; a larger one is a dynamic domain and a task"
                ));
            }
            for (from, targets) in relation {
                domains.check_key(down, from)?;
                if targets.is_empty() {
                    return incompatible(format!(
                        "static entry {from} lists no upstream keys; omit nothing, list them"
                    ));
                }
                let mut seen = BTreeSet::new();
                for target in targets {
                    domains.check_key(up, target)?;
                    if !seen.insert(target) {
                        return incompatible(format!("static entry {from} repeats {target}"));
                    }
                }
            }
            Ok(())
        }
        Mapping::All | Mapping::Latest { .. } => {
            if matches!(up_domain, Domain::Multi(_)) {
                return incompatible(format!(
                    "{} over multi domain {up} would enumerate a product; map its dimensions",
                    mapping.kind()
                ));
            }
            if let Mapping::Latest { n: 0 } = mapping {
                return incompatible("latest needs n >= 1");
            }
            Ok(())
        }
        Mapping::Multi { dimensions: map } => {
            let down = down.unwrap_or_default();
            let down_dims = dimensions(domains, down)?;
            let up_dims = dimensions(domains, up)?;
            for name in map.keys() {
                if !up_dims.iter().any(|(dim, _)| dim == name) {
                    return incompatible(format!("{up} has no dimension {name}"));
                }
            }
            for (name, target) in &up_dims {
                match map.get(name) {
                    None => {
                        return fail(
                            Code::BroadcastRequired,
                            format!(
                                "dimension {name} of {up} is not mapped; declare all() to broadcast"
                            ),
                        );
                    }
                    Some(DimensionSource::All) => (),
                    Some(DimensionSource::Match { from, mapping }) => {
                        let Some((_, source)) = down_dims.iter().find(|(dim, _)| dim == from)
                        else {
                            return incompatible(format!("{down} has no dimension {from}"));
                        };
                        if matches!(**mapping, Mapping::Multi { .. } | Mapping::Whole) {
                            return incompatible(
                                "a dimension maps by identity, window, static, all or latest",
                            );
                        }
                        validate(domains, mapping, Some(source), Some(target))?;
                    }
                }
            }
            Ok(())
        }
    }
}

/// Whether every upstream slice `mapping` yields lies wholly before the
/// downstream window it maps from: a window with `offset <= -1` between
/// aligned time domains (or a multi map with such a dimension). Only such
/// an edge may close a cycle through assets.
pub fn lies_before(domains: &Domains, mapping: &Mapping, down: &str, up: &str) -> bool {
    match mapping {
        Mapping::Window { offset, .. } if *offset <= -1 => {
            match (time(domains, down), time(domains, up)) {
                (Ok(Some(down)), Ok(Some(up))) => aligned(up, down),
                _ => false,
            }
        }
        Mapping::Multi { dimensions: map } => {
            let (Ok(down_dims), Ok(up_dims)) = (dimensions(domains, down), dimensions(domains, up))
            else {
                return false;
            };
            map.iter().any(|(name, source)| match source {
                DimensionSource::Match { from, mapping } => {
                    let source = down_dims.iter().find(|(dim, _)| dim == from);
                    let target = up_dims.iter().find(|(dim, _)| dim == name);
                    matches!((source, target), (Some((_, s)), Some((_, t))) if lies_before(domains, mapping, s, t))
                }
                DimensionSource::All => false,
            })
        }
        _ => false,
    }
}

/// Every boundary of `down` is a boundary of `up`.
fn aligned(up: &TimeDomain, down: &TimeDomain) -> bool {
    if up.same_key_space(down) {
        return true;
    }
    let (u, d) = (up.spec(), down.spec());
    if u.timezone != d.timezone || up.offsets() != down.offsets() {
        return false;
    }
    match (u.grain, d.grain) {
        (Grain::Hour, Grain::Day | Grain::Week | Grain::Month) => {
            (d.offset_s - u.offset_s).rem_euclid(3600) == 0
        }
        (Grain::Day, Grain::Week | Grain::Month) => d.offset_s == u.offset_s,
        _ => false,
    }
}

struct Collect<'a> {
    out: BTreeMap<String, SliceState>,
    limit: usize,
    up: &'a str,
}

impl Collect<'_> {
    fn add(&mut self, key: String, state: SliceState) -> Result<(), Error> {
        self.out.insert(key, state);
        if self.out.len() > self.limit {
            return too_large(self.up, self.limit);
        }
        Ok(())
    }
}

fn too_large<T>(up: &str, limit: usize) -> Result<T, Error> {
    fail(
        Code::SelectionTooLarge,
        format!(
            "more than {limit} slices of {up} on one invocation; split the work with rflow backfills"
        ),
    )
}

/// The upstream slices `mapping` requires for `down_keys` of domain `down`
/// (`None`: the task has no partitioned output; `whole` then takes the
/// run's selection of `up`), for an upstream asset in domain `up` (`None`:
/// unpartitioned, one slice with key `""`) with `extent`.
#[allow(clippy::too_many_arguments)]
pub fn map_slices(
    domains: &Domains,
    mapping: &Mapping,
    down: Option<&str>,
    up: Option<&str>,
    extent: &Extent,
    down_keys: &[String],
    pinned: &Pinned<'_>,
    limit: usize,
) -> Result<Vec<Slice>, Error> {
    validate(domains, mapping, down, up)?;
    let Some(up) = up else {
        return Ok(vec![Slice {
            key: String::new(),
            state: SliceState::Required,
        }]);
    };
    let mut collect = Collect {
        out: BTreeMap::new(),
        limit,
        up,
    };
    match (mapping, down) {
        (Mapping::Whole, _) => {
            let Some(selection) = pinned.selections.get(up) else {
                return fail(
                    Code::MappingUnresolved,
                    format!("the task has no partitioned output; the run must select {up}"),
                );
            };
            let page = page(domains, up, selection, extent, pinned, None, limit)?;
            if page.next.is_some() {
                return too_large(up, limit);
            }
            for slice in page.slices {
                collect.add(slice.key, slice.state)?;
            }
        }
        (Mapping::All | Mapping::Latest { .. }, _) => {
            for slice in members(domains, mapping, up, extent, pinned, limit)? {
                collect.add(slice.key, slice.state)?;
            }
        }
        (Mapping::Multi { dimensions: map }, Some(down)) => {
            multi(
                domains,
                map,
                down,
                up,
                extent,
                down_keys,
                pinned,
                &mut collect,
            )?;
        }
        (_, Some(down)) => {
            for down_key in down_keys {
                one(
                    domains,
                    mapping,
                    down,
                    up,
                    extent,
                    down_key,
                    pinned,
                    &mut collect,
                )?;
            }
        }
        (_, None) => unreachable!("validate refuses a keyed mapping with no output"),
    }
    Ok(collect
        .out
        .into_iter()
        .map(|(key, state)| Slice { key, state })
        .collect())
}

/// `all` and `latest(n)` over a non-multi upstream domain.
fn members(
    domains: &Domains,
    mapping: &Mapping,
    up: &str,
    extent: &Extent,
    pinned: &Pinned<'_>,
    limit: usize,
) -> Result<Vec<Slice>, Error> {
    match mapping {
        Mapping::All => {
            let slices = all_members(domains, up, extent, pinned, None, limit.saturating_add(1))?;
            if slices.len() > limit {
                return too_large(up, limit);
            }
            Ok(slices)
        }
        Mapping::Latest { n } => {
            let n = *n as usize;
            if n > limit {
                return too_large(up, limit);
            }
            latest(domains, up, extent, pinned, n)
        }
        _ => unreachable!("members is for all and latest"),
    }
}

fn latest(
    domains: &Domains,
    up: &str,
    extent: &Extent,
    pinned: &Pinned<'_>,
    n: usize,
) -> Result<Vec<Slice>, Error> {
    let required = |key: String| Slice {
        key,
        state: SliceState::Required,
    };
    let mut out: Vec<Slice> = match domains.get(up)? {
        Domain::Time(time) => {
            let anchor = match extent.end_s {
                Some(end) if end <= pinned.cut_s => end - 1,
                _ => pinned.cut_s,
            };
            let mut current = time.containing(anchor)?;
            let mut out = Vec::new();
            // Steps: the open or out-of-range anchor, the excluded keys,
            // then n members.
            let mut budget = n + extent.exclude.len() + 2;
            while out.len() < n && budget > 0 {
                budget -= 1;
                match time_state(current.1, extent, pinned.cut_s) {
                    SliceState::Required if !extent.exclude.contains(&current.0) => {
                        out.push(required(current.0.clone()))
                    }
                    SliceState::OutOfRange
                        if extent
                            .start_s
                            .is_some_and(|start| current.1.start_s < start) =>
                    {
                        break;
                    }
                    _ => (),
                }
                if out.len() == n {
                    break;
                }
                current = time.previous(&current.0)?;
            }
            out.reverse();
            out
        }
        Domain::Static(fixed) => {
            let kept: Vec<&String> = fixed
                .keys()
                .iter()
                .filter(|key| !extent.exclude.contains(*key))
                .collect();
            kept[kept.len().saturating_sub(n)..]
                .iter()
                .map(|key| required((*key).clone()))
                .collect()
        }
        Domain::Dynamic => {
            let rows = pinned
                .membership
                .last(up, n + extent.exclude.len())
                .map_err(Error::Membership)?;
            let kept: Vec<String> = rows
                .into_iter()
                .map(|(key, _)| key)
                .filter(|key| !extent.exclude.contains(key))
                .collect();
            kept[kept.len().saturating_sub(n)..]
                .iter()
                .cloned()
                .map(required)
                .collect()
        }
        Domain::Multi(_) => unreachable!("validate refuses latest over multi"),
    };
    out.sort();
    Ok(out)
}

/// The union of downstream windows `offset - span + 1 ..= offset` from
/// `key`.
fn window_range(down: &TimeDomain, key: &str, offset: i64, span: i64) -> Result<Window, Error> {
    let (_, last) = down.shift(key, offset)?;
    let (_, first) = down.shift(key, offset - span + 1)?;
    Ok(Window {
        start_s: first.start_s,
        end_s: last.end_s,
    })
}

/// One downstream key through a single-domain mapping.
#[allow(clippy::too_many_arguments)]
fn one(
    domains: &Domains,
    mapping: &Mapping,
    down: &str,
    up: &str,
    extent: &Extent,
    down_key: &str,
    pinned: &Pinned<'_>,
    collect: &mut Collect<'_>,
) -> Result<(), Error> {
    domains.check_key(down, down_key)?;
    match mapping {
        Mapping::Identity => {
            let state = domains.state(up, down_key, extent, pinned)?;
            collect.add(down_key.to_owned(), state)
        }
        Mapping::Window { offset, span } => {
            let (Some(down_time), Some(up_time)) = (time(domains, down)?, time(domains, up)?)
            else {
                unreachable!("validate checks window sides");
            };
            let range = window_range(down_time, down_key, *offset, *span)?;
            let mut current = up_time.containing(range.start_s)?;
            while current.1.start_s < range.end_s {
                if current.1.intersects(range) {
                    let state = domains.state(up, &current.0, extent, pinned)?;
                    collect.add(current.0.clone(), state)?;
                }
                if current.1.end_s >= range.end_s {
                    break;
                }
                current = up_time.next(&current.0)?;
            }
            Ok(())
        }
        Mapping::Static { relation } => {
            let Some(targets) = relation.get(down_key) else {
                return fail(
                    Code::MappingUnresolved,
                    format!("the static relation has no entry for {down_key}"),
                );
            };
            for target in targets {
                let state = domains.state(up, target, extent, pinned)?;
                collect.add(target.clone(), state)?;
            }
            Ok(())
        }
        Mapping::All | Mapping::Latest { .. } | Mapping::Multi { .. } | Mapping::Whole => {
            unreachable!("handled by map_slices")
        }
    }
}

/// A multi map: per downstream coordinate, each upstream dimension's keys,
/// then their product (bounded by the limit before it is built).
#[allow(clippy::too_many_arguments)]
fn multi(
    domains: &Domains,
    map: &BTreeMap<String, DimensionSource>,
    down: &str,
    up: &str,
    extent: &Extent,
    down_keys: &[String],
    pinned: &Pinned<'_>,
    collect: &mut Collect<'_>,
) -> Result<(), Error> {
    let down_dims = dimensions(domains, down)?;
    let up_dims = dimensions(domains, up)?;
    let up_is_multi = matches!(domains.get(up)?, Domain::Multi(_));
    // Dimension extents: time bounds and open windows; exclusion applies
    // to whole coordinates.
    let dimension_extent = Extent {
        start_s: extent.start_s,
        end_s: extent.end_s,
        exclude: BTreeSet::new(),
        include_open: extent.include_open,
    };
    let mut broadcast: BTreeMap<&str, Vec<Slice>> = BTreeMap::new();
    for down_key in down_keys {
        domains.check_key(down, down_key)?;
        let parts = key::split(down_key);
        let mut lists: Vec<Vec<Slice>> = Vec::with_capacity(up_dims.len());
        for (name, target) in &up_dims {
            let dim_extent = if up_is_multi {
                if time(domains, target)?.is_some() {
                    dimension_extent.clone()
                } else {
                    Extent::default()
                }
            } else {
                extent.clone()
            };
            let list = match &map[name] {
                DimensionSource::All => match broadcast.get(name.as_str()) {
                    Some(list) => list.clone(),
                    None => {
                        let list = members(
                            domains,
                            &Mapping::All,
                            target,
                            &dim_extent,
                            pinned,
                            collect.limit,
                        )?;
                        broadcast.insert(name, list.clone());
                        list
                    }
                },
                DimensionSource::Match { from, mapping } => {
                    let at = down_dims
                        .iter()
                        .position(|(dim, _)| dim == from)
                        .expect("validated dimension");
                    let mut sub = Collect {
                        out: BTreeMap::new(),
                        limit: collect.limit,
                        up,
                    };
                    match **mapping {
                        Mapping::All | Mapping::Latest { .. } => {
                            for slice in members(
                                domains,
                                mapping,
                                target,
                                &dim_extent,
                                pinned,
                                collect.limit,
                            )? {
                                sub.add(slice.key, slice.state)?;
                            }
                        }
                        _ => one(
                            domains,
                            mapping,
                            &down_dims[at].1,
                            target,
                            &dim_extent,
                            parts[at],
                            pinned,
                            &mut sub,
                        )?,
                    }
                    sub.out
                        .into_iter()
                        .map(|(key, state)| Slice { key, state })
                        .collect()
                }
            };
            lists.push(list);
        }
        let size = lists
            .iter()
            .try_fold(1usize, |size, list| size.checked_mul(list.len()))
            .unwrap_or(usize::MAX);
        if size > collect.limit {
            return too_large(up, collect.limit);
        }
        if size == 0 {
            continue;
        }
        let mut index = vec![0usize; lists.len()];
        'product: loop {
            let parts: Vec<&str> = index
                .iter()
                .zip(&lists)
                .map(|(at, list)| list[*at].key.as_str())
                .collect();
            let coordinate = key::join(&parts);
            let state = if up_is_multi && extent.exclude.contains(&coordinate) {
                SliceState::OutOfRange
            } else {
                index
                    .iter()
                    .zip(&lists)
                    .map(|(at, list)| list[*at].state)
                    .max()
                    .unwrap_or(SliceState::Required)
            };
            collect.add(coordinate, state)?;
            // Odometer step over the bounded lists.
            let mut digit = lists.len();
            loop {
                if digit == 0 {
                    break 'product;
                }
                digit -= 1;
                index[digit] += 1;
                if index[digit] < lists[digit].len() {
                    break;
                }
                index[digit] = 0;
            }
        }
    }
    Ok(())
}
