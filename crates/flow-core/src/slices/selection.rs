//! Run selections (`context.partitions`) and lazy paging.
//!
//! `{DOMAIN: {"keys": [...]} | {"range": [FIRST, LAST]} | "all"}`. Ranges
//! are inclusive and need an ordered key space: a time domain, or a multi
//! coordinate pair that differs only in one time dimension. Every page is
//! computed from its cursor in `O(limit)` steps; nothing is materialized
//! beyond one page.

use super::{
    diagnostic::{Code, Error, fail},
    domain::{Domain, Domains, Extent, Pinned, Slice, SliceState, time_state},
    key,
    time::TimeDomain,
};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// One domain's selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Selection {
    /// Distinct keys in byte order.
    Keys(Vec<String>),
    /// Inclusive, in domain order.
    Range { first: String, last: String },
    /// Every member at the pin.
    All,
}

impl Selection {
    /// A key list, deduplicated into canonical byte order.
    pub fn keys<I, S>(keys: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let set: BTreeSet<String> = keys.into_iter().map(Into::into).collect();
        Self::Keys(set.into_iter().collect())
    }

    pub fn range(first: &str, last: &str) -> Self {
        Self::Range {
            first: first.to_owned(),
            last: last.to_owned(),
        }
    }

    pub fn to_json(&self) -> Value {
        match self {
            Self::Keys(keys) => json!({ "keys": keys }),
            Self::Range { first, last } => json!({ "range": [first, last] }),
            Self::All => json!("all"),
        }
    }
}

/// A run's selection: one [`Selection`] per domain.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Selections {
    by_domain: BTreeMap<String, Selection>,
}

fn invalid<T>(message: impl Into<String>) -> Result<T, Error> {
    fail(Code::SelectionInvalid, message)
}

impl Selections {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with(mut self, domain: &str, selection: Selection) -> Self {
        self.by_domain.insert(domain.to_owned(), selection);
        self
    }

    pub fn get(&self, domain: &str) -> Option<&Selection> {
        self.by_domain.get(domain)
    }

    pub fn is_empty(&self) -> bool {
        self.by_domain.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &Selection)> {
        self.by_domain
            .iter()
            .map(|(domain, selection)| (domain.as_str(), selection))
    }

    /// Parse `context.partitions`. Shape only; [`Self::validate`] checks
    /// the keys against the domains.
    pub fn parse(value: &Value) -> Result<Self, Error> {
        let Some(object) = value.as_object() else {
            return invalid("partitions is an object of domain selections");
        };
        let mut by_domain = BTreeMap::new();
        for (domain, item) in object {
            if !key::valid_key(domain) {
                return invalid(format!("{domain:?} is not a domain name"));
            }
            let selection = match item {
                Value::String(word) if word == "all" => Selection::All,
                Value::Object(fields) if fields.len() == 1 => {
                    let strings = |value: &Value| -> Option<Vec<String>> {
                        value
                            .as_array()?
                            .iter()
                            .map(|item| {
                                item.as_str()
                                    .filter(|text| key::valid_slice(text))
                                    .map(str::to_owned)
                            })
                            .collect()
                    };
                    match (fields.get("keys"), fields.get("range")) {
                        (Some(keys), None) => match strings(keys) {
                            Some(keys) if !keys.is_empty() => Selection::keys(keys),
                            _ => {
                                return invalid(format!(
                                    "{domain}: keys is a nonempty list of partition keys"
                                ));
                            }
                        },
                        (None, Some(range)) => match strings(range).as_deref() {
                            Some([first, last]) => Selection::range(first, last),
                            _ => {
                                return invalid(format!(
                                    "{domain}: range is [FIRST, LAST] partition keys"
                                ));
                            }
                        },
                        _ => {
                            return invalid(format!(
                                "{domain}: a selection is keys, range or \"all\""
                            ));
                        }
                    }
                }
                _ => {
                    return invalid(format!("{domain}: a selection is keys, range or \"all\""));
                }
            };
            by_domain.insert(domain.clone(), selection);
        }
        Ok(Self { by_domain })
    }

    /// The canonical JSON (sorted domains, deduplicated sorted keys).
    pub fn to_json(&self) -> Value {
        Value::Object(
            self.by_domain
                .iter()
                .map(|(domain, selection)| (domain.clone(), selection.to_json()))
                .collect::<Map<_, _>>(),
        )
    }

    /// Check every domain is registered, every key is a key of its domain
    /// and every range is ordered.
    pub fn validate(&self, domains: &Domains) -> Result<(), Error> {
        for (domain, selection) in &self.by_domain {
            match selection {
                Selection::Keys(keys) => {
                    for text in keys {
                        domains.check_key(domain, text)?;
                    }
                }
                Selection::Range { first, last } => {
                    range_axis(domains, domain, first, last)?;
                }
                Selection::All => {
                    domains.get(domain)?;
                }
            }
        }
        Ok(())
    }
}

/// One page of slices and the cursor for the next (`None` at the end).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    pub slices: Vec<Slice>,
    pub next: Option<String>,
}

impl Page {
    fn from_overfull(mut slices: Vec<Slice>, limit: usize) -> Self {
        let next = if slices.len() > limit {
            slices.truncate(limit);
            slices.last().map(|slice| slice.key.clone())
        } else {
            None
        };
        Self { slices, next }
    }
}

/// The axis of an ordered range: the time domain, the varying dimension's
/// index (multi only), and the fixed coordinate parts.
struct Axis<'a> {
    time: &'a TimeDomain,
    dimension: Option<usize>,
    parts: Vec<String>,
    first: String,
    last: String,
}

impl Axis<'_> {
    fn key(&self, part: &str) -> String {
        match self.dimension {
            None => part.to_owned(),
            Some(index) => {
                let mut parts: Vec<&str> = self.parts.iter().map(String::as_str).collect();
                parts[index] = part;
                key::join(&parts)
            }
        }
    }

    fn part<'k>(&self, text: &'k str) -> Option<&'k str> {
        match self.dimension {
            None => Some(text),
            Some(index) => {
                let parts = key::split(text);
                (parts.len() == self.parts.len()
                    && parts
                        .iter()
                        .enumerate()
                        .all(|(at, part)| at == index || *part == self.parts[at]))
                .then(|| parts[index])
            }
        }
    }
}

fn range_axis<'a>(
    domains: &'a Domains,
    domain: &str,
    first: &str,
    last: &str,
) -> Result<Axis<'a>, Error> {
    let unordered = |why: &str| {
        fail(
            Code::RangeUnordered,
            format!("a range over {domain} {why}; name keys instead"),
        )
    };
    let axis = match domains.get(domain)? {
        Domain::Time(time) => Axis {
            time,
            dimension: None,
            parts: Vec::new(),
            first: first.to_owned(),
            last: last.to_owned(),
        },
        Domain::Static(_) | Domain::Dynamic => {
            return unordered("has no key order");
        }
        Domain::Multi(multi) => {
            domains.check_key(domain, first)?;
            domains.check_key(domain, last)?;
            let (a, b) = (key::split(first), key::split(last));
            let differing: Vec<usize> = (0..a.len()).filter(|at| a[*at] != b[*at]).collect();
            let index = match differing[..] {
                // One coordinate: order it along its first time dimension.
                [] => multi
                    .dimensions
                    .iter()
                    .position(|(_, target)| matches!(domains.get(target), Ok(Domain::Time(_))))
                    .unwrap_or(0),
                [index] => index,
                _ => return unordered("varies more than one dimension"),
            };
            let Domain::Time(time) = domains.get(&multi.dimensions[index].1)? else {
                return unordered("varies a dimension with no key order");
            };
            Axis {
                time,
                dimension: Some(index),
                parts: a.iter().map(|part| (*part).to_owned()).collect(),
                first: a[index].to_owned(),
                last: b[index].to_owned(),
            }
        }
    };
    let (start, end) = (
        axis.time.window(&axis.first)?,
        axis.time.window(&axis.last)?,
    );
    if start.start_s > end.start_s {
        return fail(
            Code::RangeUnordered,
            format!("range {first}..{last} over {domain} runs backwards"),
        );
    }
    Ok(axis)
}

/// One page of `selection` over `domain` for an asset with `extent`, after
/// the key `after` (a previous page's `next`), at most `limit` slices.
///
/// - keys: in byte order, each with its state;
/// - range: in time order, each with its state;
/// - all: the members at the pin within the extent (time: from the extent
///   start, else the table start, through the last partition the cut
///   admits; static: definition order; dynamic: ordinal order). `all` over
///   a multi domain, or over fixed-UTC time with no extent start, is
///   [`Code::SelectionUnbounded`].
pub fn page(
    domains: &Domains,
    domain: &str,
    selection: &Selection,
    extent: &Extent,
    pinned: &Pinned<'_>,
    after: Option<&str>,
    limit: usize,
) -> Result<Page, Error> {
    let take = limit.saturating_add(1);
    match selection {
        Selection::Keys(keys) => {
            let from = after.map_or(0, |after| keys.partition_point(|key| key.as_str() <= after));
            let mut slices = Vec::new();
            for text in keys[from..].iter().take(take) {
                domains.check_key(domain, text)?;
                slices.push(Slice {
                    key: text.clone(),
                    state: domains.state(domain, text, extent, pinned)?,
                });
            }
            Ok(Page::from_overfull(slices, limit))
        }
        Selection::Range { first, last } => {
            let axis = range_axis(domains, domain, first, last)?;
            let end = axis.time.window(&axis.last)?.start_s;
            let mut current = match after {
                None => {
                    let window = axis.time.window(&axis.first)?;
                    (axis.first.clone(), window)
                }
                Some(after) => {
                    let Some(part) = axis.part(after) else {
                        return fail(
                            Code::SelectionInvalid,
                            format!("cursor {after} is not in range {first}..{last}"),
                        );
                    };
                    axis.time.next(part)?
                }
            };
            let mut slices = Vec::new();
            while current.1.start_s <= end && slices.len() < take {
                let text = axis.key(&current.0);
                let state = domains.state(domain, &text, extent, pinned)?;
                slices.push(Slice { key: text, state });
                if current.1.start_s == end {
                    break;
                }
                current = axis.time.next(&current.0)?;
            }
            Ok(Page::from_overfull(slices, limit))
        }
        Selection::All => {
            let slices = all_members(domains, domain, extent, pinned, after, take)?;
            Ok(Page::from_overfull(slices, limit))
        }
    }
}

/// Up to `take` members after `after`, in domain order, within `extent`.
pub(crate) fn all_members(
    domains: &Domains,
    domain: &str,
    extent: &Extent,
    pinned: &Pinned<'_>,
    after: Option<&str>,
    take: usize,
) -> Result<Vec<Slice>, Error> {
    let required = |text: &str| Slice {
        key: text.to_owned(),
        state: SliceState::Required,
    };
    match domains.get(domain)? {
        Domain::Time(time) => {
            let mut current = match after {
                Some(after) => time.next(after)?,
                None => {
                    let start = match (extent.start_s, time.horizon()) {
                        (Some(start), _) => start,
                        (None, Some((start, _))) => start,
                        (None, None) => {
                            return fail(
                                Code::SelectionUnbounded,
                                format!("all of {domain} needs the asset's start"),
                            );
                        }
                    };
                    time.first_at_or_after(start)?
                }
            };
            let mut out = Vec::new();
            while out.len() < take {
                match time_state(current.1, extent, pinned.cut_s) {
                    SliceState::Required if !extent.exclude.contains(&current.0) => {
                        out.push(required(&current.0))
                    }
                    SliceState::Required => (),
                    // Past the cut or the extent end: later windows are too.
                    _ => break,
                }
                if out.len() == take {
                    break;
                }
                current = time.next(&current.0)?;
            }
            Ok(out)
        }
        Domain::Static(fixed) => {
            let from = match after {
                None => 0,
                Some(after) => match fixed.ordinal(after) {
                    Some(ordinal) => ordinal as usize + 1,
                    None => {
                        return fail(
                            Code::SelectionInvalid,
                            format!("cursor {after} is not a key of {domain}"),
                        );
                    }
                },
            };
            Ok(fixed.keys()[from.min(fixed.keys().len())..]
                .iter()
                .filter(|text| !extent.exclude.contains(*text))
                .take(take)
                .map(|text| required(text))
                .collect())
        }
        Domain::Dynamic => {
            let mut cursor = match after {
                None => None,
                Some(after) => match pinned
                    .membership
                    .ordinal(domain, after)
                    .map_err(Error::Membership)?
                {
                    Some(ordinal) => Some(ordinal),
                    None => {
                        return fail(
                            Code::SelectionInvalid,
                            format!("cursor {after} is not a member of {domain}"),
                        );
                    }
                },
            };
            let mut out = Vec::new();
            // Excluded members are skipped; each read is at most one page.
            loop {
                let rows = pinned
                    .membership
                    .after(domain, cursor, take - out.len())
                    .map_err(Error::Membership)?;
                let Some((_, ordinal)) = rows.last() else {
                    return Ok(out);
                };
                cursor = Some(*ordinal);
                out.extend(
                    rows.iter()
                        .filter(|(text, _)| !extent.exclude.contains(text))
                        .map(|(text, _)| required(text)),
                );
                if out.len() >= take {
                    return Ok(out);
                }
            }
        }
        Domain::Multi(_) => fail(
            Code::SelectionUnbounded,
            format!("all of multi domain {domain} would enumerate a product; select keys"),
        ),
    }
}
