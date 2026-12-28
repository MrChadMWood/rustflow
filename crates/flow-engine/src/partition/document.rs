//! Domain and extent documents: what a plan names, what a domain revision
//! stores, and how both become `flow_core::slices` values.
//!
//! - A plan names each domain by its key-space definition ([`DomainSpec`]):
//!   everything but a time domain's pinned calendar. A tzdata refresh then
//!   changes the domain's revision, never the flow revision.
//! - A domain revision stores its definition document as
//!   [`crate::partition_domains`] defines it (the canonical object of its
//!   values by path, a time domain's pinned `calendar` included).
//!   [`DomainSpec::of_document`] reads the definition back without the
//!   calendar, so a plan compares definitions, and [`build`] reads the key
//!   spaces.
//! - An asset binds one domain with an [`ExtentSpec`] (first and last key in
//!   range, excluded keys, open windows), stored as
//!   `asset_partition.document`.

use crate::partition_domains::parse_definition;
use crate::project::canonical;
use flow_core::slices::{self, Code, Diagnostic, Domain, Domains, Extent, StaticDomain, TimeSpec};
use flow_model::identity::blob_digest;
use flow_store_api::partitions::DomainKind;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet};

fn is_false(value: &bool) -> bool {
    !*value
}

/// The longest domain name (`partition_domain.name`).
pub const MAX_DOMAIN_NAME_BYTES: usize = crate::partition_domains::MAX_DOMAIN_NAME;

/// Whether `name` can name a domain.
pub fn valid_domain_name(name: &str) -> bool {
    name.len() <= MAX_DOMAIN_NAME_BYTES && slices::key::valid_key(name)
}

/// One dimension of a multi domain: its name, and the (non-multi) domain
/// that gives its keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dimension {
    pub name: String,
    pub domain: String,
}

/// A domain's key-space definition, as a plan names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DomainSpec {
    /// Hour, day, week or month windows of a timezone.
    Time(TimeSpec),
    /// An ordered key list; a key's ordinal is its position.
    Static { keys: Vec<String> },
    /// Members come from `partition_member` rows only.
    Dynamic {},
    /// Named dimensions in declared order; coordinates join their keys by
    /// `|`.
    Multi { dimensions: Vec<Dimension> },
}

impl DomainSpec {
    pub fn kind(&self) -> DomainKind {
        match self {
            Self::Time(_) => DomainKind::Time,
            Self::Static { .. } => DomainKind::Static,
            Self::Dynamic {} => DomainKind::Dynamic,
            Self::Multi { .. } => DomainKind::Multi,
        }
    }

    /// The checks that need neither other domains nor a calendar.
    pub fn check(&self) -> Result<(), Diagnostic> {
        match self {
            Self::Time(spec) => spec.check(),
            Self::Static { keys } => StaticDomain::new(keys.clone()).map(drop),
            Self::Dynamic {} => Ok(()),
            Self::Multi { dimensions } => {
                if !(2..=slices::domain::MAX_DIMENSIONS).contains(&dimensions.len()) {
                    return Err(Diagnostic::new(
                        Code::DomainInvalid,
                        format!(
                            "a multi domain has 2 to {} dimensions",
                            slices::domain::MAX_DIMENSIONS
                        ),
                    ));
                }
                let mut names = BTreeSet::new();
                for dimension in dimensions {
                    if !slices::key::valid_key(&dimension.name) || !names.insert(&dimension.name) {
                        return Err(Diagnostic::new(
                            Code::DomainInvalid,
                            format!("dimension {:?} is invalid or repeated", dimension.name),
                        ));
                    }
                }
                Ok(())
            }
        }
    }

    /// The stored definition document of a kind that needs no calendar;
    /// `None` for a time domain, whose calendar a project apply pins.
    pub fn document(&self) -> Option<String> {
        let object = match self {
            Self::Time(_) => return None,
            Self::Static { keys } => json!({"kind": "static", "keys": keys}),
            Self::Dynamic {} => json!({"kind": "dynamic"}),
            Self::Multi { dimensions } => json!({
                "kind": "multi",
                "dimensions": dimensions
                    .iter()
                    .map(|dimension| [dimension.name.as_str(), dimension.domain.as_str()])
                    .collect::<Vec<_>>(),
            }),
        };
        Some(canonical(&object))
    }

    /// The definition a stored definition document describes, its
    /// calendar aside; `None` when it does not parse.
    pub fn of_document(document: &str) -> Option<Self> {
        let parsed: Json = serde_json::from_str(document).ok()?;
        let mut object = parsed.as_object()?.clone();
        let kind = object.remove("kind")?;
        match kind.as_str()? {
            "dynamic" => object.is_empty().then_some(Self::Dynamic {}),
            "static" => serde_json::from_value(Json::Object(object))
                .ok()
                .map(|keys: StaticKeys| Self::Static { keys: keys.keys }),
            "multi" => {
                let pairs: MultiPairs = serde_json::from_value(Json::Object(object)).ok()?;
                Some(Self::Multi {
                    dimensions: pairs
                        .dimensions
                        .into_iter()
                        .map(|(name, domain)| Dimension { name, domain })
                        .collect(),
                })
            }
            "time" => {
                object.remove("calendar");
                object.retain(|_, value| !value.is_null());
                serde_json::from_value(Json::Object(object))
                    .ok()
                    .map(Self::Time)
            }
            _ => None,
        }
    }

    pub fn describe(&self) -> String {
        match self {
            Self::Time(spec) => format!("time ({}, {})", spec.grain.as_str(), spec.timezone),
            Self::Static { keys } => format!("static ({} keys)", keys.len()),
            Self::Dynamic {} => "dynamic".to_owned(),
            Self::Multi { dimensions } => format!(
                "multi ({})",
                dimensions
                    .iter()
                    .map(|d| format!("{}={}", d.name, d.domain))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StaticKeys {
    keys: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MultiPairs {
    dimensions: Vec<(String, String)>,
}

/// The key spaces of stored definition `documents` by domain: non-multi
/// first, then multi domains over them.
pub fn build(documents: &BTreeMap<String, String>) -> Result<Domains, Diagnostic> {
    let invalid = |name: &str, why: String| {
        Diagnostic::new(
            Code::DomainInvalid,
            format!("partition domain {name}: {why}"),
        )
    };
    let mut multi = Vec::new();
    let mut domains = Domains::new();
    for (name, document) in documents {
        match parse_definition(document).map_err(|why| invalid(name, why))? {
            domain @ Domain::Multi(_) => multi.push((name, domain)),
            domain => domains.insert(name, domain)?,
        }
    }
    for (name, domain) in multi {
        domains.insert(name, domain)?;
    }
    Ok(domains)
}

/// An asset's extent in its domain, as keys: the first and last key in
/// range (of the domain, or of a multi domain's one time dimension), keys
/// outside it, and whether open time windows are members.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtentSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude: Vec<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_open: bool,
}

impl ExtentSpec {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// `asset_partition.document`.
    pub fn text(&self) -> String {
        serde_json::to_string(self).expect("extent serializes")
    }

    /// The extent over `domain`'s pinned key space.
    pub fn extent(&self, domains: &Domains, domain: &str) -> Result<Extent, slices::Error> {
        let mut extent = Extent {
            include_open: self.include_open,
            ..Extent::default()
        };
        if self.start.is_some() || self.end.is_some() {
            let time = match domains.get(domain)? {
                Domain::Time(time) => time,
                Domain::Multi(multi) => {
                    let mut times = multi
                        .dimensions
                        .iter()
                        .filter_map(|(_, target)| match domains.get(target) {
                            Ok(Domain::Time(time)) => Some(time),
                            _ => None,
                        });
                    match (times.next(), times.next()) {
                        (Some(time), None) => time,
                        _ => {
                            return Err(Diagnostic::new(
                                Code::DomainInvalid,
                                format!("start and end need one time dimension of {domain}"),
                            )
                            .into());
                        }
                    }
                }
                _ => {
                    return Err(Diagnostic::new(
                        Code::DomainInvalid,
                        format!("start and end are for time domains; {domain} is not one"),
                    )
                    .into());
                }
            };
            if let Some(start) = &self.start {
                extent.start_s = Some(time.window(start)?.start_s);
            }
            if let Some(end) = &self.end {
                extent.end_s = Some(time.window(end)?.end_s);
            }
        }
        for key in &self.exclude {
            domains.check_key(domain, key)?;
            extent.exclude.insert(key.clone());
        }
        Ok(extent)
    }
}

/// An asset's binding as a plan declares it: its domain and extent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetPartitionSpec {
    pub domain: String,
    #[serde(default, skip_serializing_if = "ExtentSpec::is_empty")]
    pub extent: ExtentSpec,
}

impl AssetPartitionSpec {
    /// `asset_partition.digest`.
    pub fn digest(&self) -> String {
        blob_digest(
            format!(
                "rustflow/asset-partition/v1\0{}\0{}",
                self.domain,
                self.extent.text()
            )
            .as_bytes(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_core::slices::{Grain, WeekStart};

    /// A time domain's stored document as a project apply writes it, with
    /// a fixed-offset calendar over the whole test horizon.
    fn time_document(spec: &TimeSpec) -> String {
        let mut object = serde_json::to_value(spec).unwrap();
        object["kind"] = json!("time");
        object["offset_s"] = json!(spec.offset_s);
        object["day"] = Json::Null;
        object["calendar"] = json!({
            "zone": spec.timezone,
            "start_utc": "1970-01-01T00:00:00Z",
            "end_utc": "2096-01-01T00:00:00Z",
            "intervals": [[0, 3_976_214_400_i64, 0]],
        });
        canonical(&object)
    }

    #[test]
    fn definitions_read_back_from_their_stored_documents() {
        for definition in [
            DomainSpec::Static {
                keys: vec!["us".into(), "eu".into()],
            },
            DomainSpec::Dynamic {},
            DomainSpec::Multi {
                dimensions: vec![
                    Dimension {
                        name: "date".into(),
                        domain: "days".into(),
                    },
                    Dimension {
                        name: "region".into(),
                        domain: "regions".into(),
                    },
                ],
            },
        ] {
            let document = definition.document().unwrap();
            assert_eq!(DomainSpec::of_document(&document), Some(definition));
        }
        assert_eq!(
            DomainSpec::Dynamic {}.document().unwrap(),
            r#"{"kind":"dynamic"}"#
        );
        let mut spec = TimeSpec::new(Grain::Week, "UTC");
        spec.week_start = Some(WeekStart::Monday);
        let time = DomainSpec::Time(spec.clone());
        assert_eq!(time.document(), None);
        assert_eq!(DomainSpec::of_document(&time_document(&spec)), Some(time));
        assert_eq!(
            DomainSpec::of_document(r#"{"keys":[],"kind":"dynamic"}"#),
            None
        );
        assert_eq!(DomainSpec::of_document(r#"{"kind":"static","x":1}"#), None);
    }

    #[test]
    fn extents_lower_keys_to_window_bounds() {
        let documents = BTreeMap::from([(
            "days".to_owned(),
            time_document(&TimeSpec::new(Grain::Day, "UTC")),
        )]);
        let domains = build(&documents).unwrap();
        let extent = ExtentSpec {
            start: Some("2024-01-01".into()),
            end: Some("2024-01-31".into()),
            exclude: vec!["2024-01-15".into()],
            include_open: false,
        }
        .extent(&domains, "days")
        .unwrap();
        assert_eq!(extent.start_s, Some(1_704_067_200));
        assert_eq!(extent.end_s, Some(1_704_067_200 + 31 * 86_400));
        assert!(extent.exclude.contains("2024-01-15"));
        let bad = ExtentSpec {
            start: Some("2024-01".into()),
            ..ExtentSpec::default()
        };
        assert_eq!(
            bad.extent(&domains, "days").unwrap_err().code(),
            Some(Code::KeyInvalid)
        );
    }
}
