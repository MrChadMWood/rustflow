//! Partition domains as project resources (R32-M4-01, PT-05): the
//! `partitions:` section's dynamic and static domains, and the time domains
//! derived from code, planned and applied beside flows and automations as
//! actions of kind `partition_domain`.
//!
//! A desired domain is its effective values (see
//! [`crate::partition_domains`] for the paths); the plan adds a time
//! domain's derived `calendar`, the offset table of its timezone pinned as
//! a schedule's is ([`super::pin_calendar`]): a timezone data change that
//! moves an offset in the horizon shows as an `update` and becomes a new
//! revision at apply. The calendar's source (`tzif:<digest>`) is
//! provenance, not state.
//!
//! Actions:
//!
//! | Action | Apply writes |
//! | --- | --- |
//! | `create` | the domain at revision 1 (`active`), its revision row, and a static domain's keys as members of revision 1 (ordinal = position, source `project`) |
//! | `update`, `adopt`, `reactivate` | the definition: when its digest changed, a new revision with its revision row, and a static domain's changed keys (a removed or moved key's member row is retired at the new revision, a new or moved key gets a new row); the owner; `active` |
//! | `retire` | `retired`; the revision, definition and members stay |
//!
//! A domain's kind never changes (`PARTITION_DOMAIN_CONFLICT`). Membership
//! of a dynamic domain is operational state, like a cursor: no plan reads
//! it, compares it or changes it, and the plan base does not cover it, so a
//! membership change between plan and apply never makes a plan stale. A
//! domain the project no longer declares is warned about
//! (`PARTITION_DOMAIN_MISSING`, `partitions.on-missing: warn`, the default)
//! or retired (`retire`). A retired domain keeps its history; declaring it
//! again reactivates it. One `direct` (registered by a submission without a
//! project) is adopted; one another project applied is refused
//! (`RESOURCE_OWNED_ELSEWHERE`) unless the plan takes ownership. No
//! operator command changes a definition, so a domain has no `drifted`
//! action.
//!
//! Apply takes the domain rows (lock 10) last, ascending by name, after
//! every other row of the apply.
//!
//! Asset bindings (PT-06): the binding of every partitioned asset the
//! applied flows' plans record (`PlanSpec.partitions.assets`) is a project
//! resource of kind `asset_partition`, beside the domains. Its values are
//! its `domain` and `extent`. Flows that bind one asset differently are
//! refused (`ASSET_PARTITION_CONFLICT`, naming both flows), as is a change
//! of a stored binding's domain, which never changes; an extent change is
//! an `update`. A `direct` binding (registered by a submission without a
//! project) is adopted, one another project applied is refused
//! (`RESOURCE_OWNED_ELSEWHERE`) unless the plan takes ownership. A binding
//! no applied flow records any more stays: runs pinned to it keep reading
//! it. Apply writes the binding rows after the domain rows, ascending by
//! asset.

use super::*;
use crate::partition_domains::{
    PARTITION_DOMAIN_UNKNOWN, definition_document, definition_values, domain_kind, parse_definition,
};
use flow_core::slices::Domain;
use flow_store_api::partitions::{
    AssetPartitionRow, DomainKind, DomainRevisionRow, DomainState, PartitionDomainRow,
    PartitionMemberRow, PartitionMutation,
};

/// The plan action kind of a domain.
pub const ACTION_KIND: &str = "partition_domain";
/// A definition the engine refuses (a weekly domain without `week-start`,
/// a static domain without keys, an unknown option).
pub const PARTITION_DOMAIN_INVALID: &str = "PARTITION_DOMAIN_INVALID";
/// A domain declared with another kind than the stored one, or a timezone
/// the planning host has no data for.
pub const PARTITION_DOMAIN_CONFLICT: &str = "PARTITION_DOMAIN_CONFLICT";
/// A time domain's timezone the planning host has no data for, or whose
/// TZif data is refused.
pub const PARTITION_DOMAIN_TIMEZONE: &str = "PARTITION_DOMAIN_TIMEZONE";

/// The plan action kind of an asset's partition binding.
pub const ASSET_ACTION_KIND: &str = "asset_partition";
/// Two flows that bind one asset differently, or a binding whose domain
/// would change.
pub const ASSET_PARTITION_CONFLICT: &str = "ASSET_PARTITION_CONFLICT";

/// Open run selections counted for a plan's display, at most.
const COUNT_PAGE: u32 = MAX_DISCOVERY_PAGE;

/// A partition domain of the desired state.
#[derive(Debug, Clone, PartialEq)]
pub struct DesiredDomain {
    pub name: String,
    /// Effective values, `kind` included; the plan adds a time domain's
    /// `calendar`.
    pub values: Vec<Value>,
    /// A time domain's timezone as the planning host resolved it; `None`
    /// for the other kinds.
    pub calendar: Option<CalendarSource>,
}

/// The partition domains a project declares and derives.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DesiredPartitions {
    pub domains: Vec<DesiredDomain>,
    /// What to do with an applied domain the project no longer declares
    /// (`partitions.on-missing`, `warn` by default).
    pub on_missing: OnMissing,
}

/// Every domain row, by name.
pub(super) fn load_all<T: Tx>(tx: &mut T) -> Result<Vec<PartitionDomainRow>> {
    let mut rows: Vec<PartitionDomainRow> = Vec::new();
    loop {
        let after = rows.last().map(|row| row.name.clone());
        let page = tx.load_partition_domains(after.as_deref(), MAX_DISCOVERY_PAGE)?;
        let full = page.len() == MAX_DISCOVERY_PAGE as usize;
        rows.extend(page);
        if !full {
            return Ok(rows);
        }
    }
}

/// What the plan base covers of the domains: their definitions, states and
/// owners. Not the revision, which membership changes raise.
pub(super) fn digest_entries(rows: &[PartitionDomainRow]) -> Vec<Json> {
    rows.iter()
        .map(|row| {
            json!([
                row.name,
                row.kind.as_str(),
                row.state.as_str(),
                row.digest,
                row.managed_by
            ])
        })
        .collect()
}

fn value<'a>(values: &'a [Value], path: &str) -> Option<&'a Json> {
    values
        .iter()
        .find(|value| value.path == path)
        .map(|value| &value.value)
}

fn invalid(name: &str, why: impl std::fmt::Display) -> Error {
    refusal(
        PARTITION_DOMAIN_INVALID,
        format!("partition domain {name}: {why}"),
    )
}

/// The derived `calendar` value of a time domain: pinned from the planning
/// host's zone data, or the stored pin when the host has none for the same
/// zone and horizon.
fn domain_calendar(
    name: &str,
    source: &CalendarSource,
    stored: Option<&(String, Vec<Value>, i64)>,
) -> Result<Value> {
    let refused = |why: String| {
        refusal(
            PARTITION_DOMAIN_TIMEZONE,
            format!("partition domain {name}: timezone {}: {why}", source.zone),
        )
    };
    let pinned = pin_calendar(source).map_err(|error| match error {
        Error::Invalid(found) => refused(
            found
                .into_iter()
                .map(|diagnostic| diagnostic.message)
                .collect::<Vec<_>>()
                .join("; "),
        ),
        other => other,
    })?;
    let (calendar, origin) = match pinned {
        Some(pinned) => pinned,
        None => stored
            .and_then(|(_, values, _)| values.iter().find(|value| value.path == "calendar"))
            .filter(|stored| {
                stored.value["zone"] == json!(source.zone)
                    && stored.value["start_utc"] == json!(source.start_utc)
                    && stored.value["end_utc"] == json!(source.end_utc)
            })
            .map(|stored| (stored.value.clone(), stored.source.clone()))
            .ok_or_else(|| {
                refused(
                    "the planning host has no data for it (no TZif file under zoneinfo.TZPATH \
                     and no tzdata package)"
                        .to_owned(),
                )
            })?,
    };
    Ok(Value {
        path: "calendar".to_owned(),
        value: calendar,
        origin: "derived".to_owned(),
        source: origin,
    })
}

/// The keys of a static definition's values, in order.
fn static_keys(values: &[Value]) -> Vec<String> {
    value(values, "keys")
        .and_then(Json::as_array)
        .map(|keys| {
            keys.iter()
                .filter_map(Json::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

/// Plan the desired domains against the stored rows.
pub(super) fn plan<T: Tx>(
    tx: &mut T,
    desired: &Desired,
    owner: &str,
    rows: &[PartitionDomainRow],
    planned: &mut Vec<Planned>,
    warnings: &mut Vec<Json>,
) -> Result<()> {
    let declared = &desired.partitions.domains;
    let mut names = std::collections::BTreeSet::new();
    for domain in declared {
        require(
            valid_key(&domain.name)
                && domain.name.len() <= crate::partition_domains::MAX_DOMAIN_NAME
                && names.insert(domain.name.clone()),
        )?;
    }
    // A multi domain's dimensions are domains this project declares, or
    // stored ones it does not retire; none is itself multi.
    let kind_of = |name: &str| -> Option<String> {
        declared
            .iter()
            .find(|domain| domain.name == name)
            .and_then(|domain| value(&domain.values, "kind").and_then(Json::as_str))
            .map(str::to_owned)
            .or_else(|| {
                rows.iter()
                    .find(|row| row.name == name && row.state == DomainState::Active)
                    .map(|row| row.kind.as_str().to_owned())
            })
    };
    for domain in declared {
        let name = &domain.name;
        let row = rows.iter().find(|row| row.name == *name);
        let stored = row
            .map(|row| {
                let values = definition_values(&row.document).ok_or_else(|| {
                    StoreError::Corrupt(format!("document of partition domain {name}"))
                })?;
                Ok::<_, Error>((row.digest.clone(), values, row.changed_generation))
            })
            .transpose()?;
        let mut values = domain.values.clone();
        values.retain(|value| value.path != "calendar");
        let kind = value(&values, "kind")
            .and_then(Json::as_str)
            .ok_or_else(|| invalid(name, "it has no kind"))?
            .to_owned();
        if kind == "time" {
            let source = domain
                .calendar
                .as_ref()
                .ok_or_else(|| invalid(name, "a time domain needs its timezone data"))?;
            if value(&values, "timezone").and_then(Json::as_str) != Some(source.zone.as_str()) {
                return Err(invalid(name, "its calendar is not of its timezone"));
            }
            values.push(domain_calendar(name, source, stored.as_ref())?);
        }
        let values = sorted(values, &format!("partition domain {name}"))?;
        let parsed =
            parse_definition(&definition_document(&values)).map_err(|why| invalid(name, why))?;
        if let Domain::Multi(multi) = &parsed {
            for (dimension, target) in &multi.dimensions {
                match kind_of(target).as_deref() {
                    None => {
                        return Err(refusal(
                            PARTITION_DOMAIN_UNKNOWN,
                            format!(
                                "partition domain {name}: dimension {dimension} names domain \
                                 {target}, which is neither declared nor applied"
                            ),
                        ));
                    }
                    Some("multi") => {
                        return Err(invalid(
                            name,
                            format!("dimension {dimension} names multi domain {target}"),
                        ));
                    }
                    Some(_) => {}
                }
            }
        }
        let static_before = stored
            .as_ref()
            .filter(|_| row.is_some_and(|row| row.kind == DomainKind::Static))
            .map(|(_, values, _)| static_keys(values));
        let mut entry = Planned::new(ACTION_KIND, name.clone(), values, stored);
        if let Some(row) = row {
            if row.kind != domain_kind(&parsed) {
                return Err(refusal(
                    PARTITION_DOMAIN_CONFLICT,
                    format!(
                        "partition domain {name} is a {} domain, not {kind}; its kind never \
                         changes, so give the {kind} domain another name",
                        row.kind.as_str()
                    ),
                ));
            }
            ownership(&mut entry, &row.managed_by, owner, desired)?;
            if entry.forced.is_none() && row.state == DomainState::Retired {
                entry.forced = Some("reactivate");
            }
            // A static definition change shows the keys it adds and retires.
            if let Some(before) = static_before
                && entry.action() != "none"
            {
                let after = static_keys(&entry.values);
                let added: Vec<&String> =
                    after.iter().filter(|key| !before.contains(key)).collect();
                let retired: Vec<&String> =
                    before.iter().filter(|key| !after.contains(key)).collect();
                if !added.is_empty() || !retired.is_empty() {
                    entry
                        .extra
                        .insert("keys".into(), json!({"added": added, "retired": retired}));
                }
            }
        }
        planned.push(entry);
    }
    for row in rows {
        if row.managed_by != owner || names.contains(&row.name) || row.state != DomainState::Active
        {
            continue;
        }
        match desired.partitions.on_missing {
            OnMissing::Ignore => {}
            OnMissing::Warn => warnings.push(json!({
                "code": "PARTITION_DOMAIN_MISSING",
                "name": row.name,
                "kind": row.kind.as_str(),
            })),
            OnMissing::Retire => {
                let values = definition_values(&row.document).ok_or_else(|| {
                    StoreError::Corrupt(format!("document of partition domain {}", row.name))
                })?;
                let open = tx
                    .load_open_run_partitions(&row.name, None, COUNT_PAGE)?
                    .len();
                let stored = (row.digest.clone(), values.clone(), row.changed_generation);
                let mut entry = Planned::new(ACTION_KIND, row.name.clone(), values, Some(stored));
                entry.forced = Some("retire");
                entry.extra.insert("open_runs".into(), json!(open));
                planned.push(entry);
            }
        }
    }
    Ok(())
}

/// The mutations of the applied domain actions, ascending by name: each
/// takes its domain row (lock 10) under the apply's transaction.
pub(super) fn apply<T: Tx>(
    tx: &mut T,
    actions: &mut [&CheckedAction],
    owner: &str,
    generation: i64,
    now_ms: i64,
) -> Result<Vec<Mutation>> {
    let stale = || {
        refusal(
            "PROJECT_PLAN_STALE",
            "the deployment changed since this plan was computed; plan again",
        )
    };
    let edited = |why: String| refusal("PROJECT_PLAN_DIGEST", why);
    actions.sort_by(|a, b| a.name.cmp(&b.name));
    let mut mutations = Vec::new();
    let part = Mutation::Partitions;
    for action in actions.iter() {
        let digest = values_digest(&action.values);
        let document = definition_document(&action.values);
        let parsed = parse_definition(&document)
            .map_err(|why| edited(format!("partition domain {}: {why}", action.name)))?;
        let kind = domain_kind(&parsed);
        let keys = |domain: &Domain| match domain {
            Domain::Static(fixed) => fixed.keys().to_vec(),
            _ => Vec::new(),
        };
        let member = |key: &str, ordinal: usize, revision: i64| PartitionMemberRow {
            domain: action.name.clone(),
            key: key.to_owned(),
            added_revision: revision,
            ordinal: ordinal as i64,
            added_at_ms: now_ms,
            source: "project".to_owned(),
            retired_revision: None,
            retired_at_ms: None,
            retired_reason: None,
        };
        let revision_row = |revision: i64| DomainRevisionRow {
            domain: action.name.clone(),
            revision,
            digest: digest.clone(),
            document: document.clone(),
            created_at_ms: now_ms,
        };
        let row = tx.load_partition_domain(&action.name)?;
        match (action.action.as_str(), row) {
            ("create", None) => {
                mutations.push(part(PartitionMutation::PutDomain {
                    expect_revision: None,
                    row: PartitionDomainRow {
                        name: action.name.clone(),
                        kind,
                        state: DomainState::Active,
                        revision: 1,
                        digest: digest.clone(),
                        document: document.clone(),
                        managed_by: owner.to_owned(),
                        changed_generation: generation,
                        changed_at_ms: now_ms,
                    },
                }));
                mutations.push(part(PartitionMutation::InsertDomainRevision(revision_row(
                    1,
                ))));
                for (ordinal, key) in keys(&parsed).iter().enumerate() {
                    mutations.push(part(PartitionMutation::InsertMember(member(
                        key, ordinal, 1,
                    ))));
                }
            }
            (verb @ ("update" | "adopt" | "reactivate" | "retire"), Some(stored)) => {
                if stored.kind != kind {
                    return Err(stale());
                }
                let mut after = PartitionDomainRow {
                    managed_by: owner.to_owned(),
                    changed_generation: generation,
                    changed_at_ms: now_ms,
                    ..stored.clone()
                };
                if verb == "retire" {
                    if stored.managed_by != owner || stored.digest != digest {
                        return Err(stale());
                    }
                    after.state = DomainState::Retired;
                } else {
                    after.state = DomainState::Active;
                    if stored.digest != digest {
                        after.revision = stored.revision + 1;
                        after.digest = digest.clone();
                        after.document = document.clone();
                        mutations.push(part(PartitionMutation::InsertDomainRevision(
                            revision_row(after.revision),
                        )));
                        if kind == DomainKind::Static {
                            mutations.extend(
                                static_changes(
                                    tx,
                                    &stored,
                                    &keys(&parsed),
                                    after.revision,
                                    now_ms,
                                )?
                                .into_iter()
                                .map(part),
                            );
                        }
                    }
                }
                mutations.push(part(PartitionMutation::PutDomain {
                    expect_revision: Some(stored.revision),
                    row: after,
                }));
            }
            _ => return Err(stale()),
        }
    }
    Ok(mutations)
}

/// A static domain's member changes for its new key list at `revision`:
/// every live member whose key is gone or moved is retired, then every new
/// or moved key gets a member row with its position as ordinal.
fn static_changes<T: Tx>(
    tx: &mut T,
    stored: &PartitionDomainRow,
    keys: &[String],
    revision: i64,
    now_ms: i64,
) -> Result<Vec<PartitionMutation>> {
    let mut live = Vec::new();
    loop {
        let after = live
            .last()
            .map(|member: &PartitionMemberRow| member.ordinal);
        let page =
            tx.load_partition_members(&stored.name, stored.revision, after, MAX_DISCOVERY_PAGE)?;
        let full = page.len() == MAX_DISCOVERY_PAGE as usize;
        live.extend(page);
        if !full {
            break;
        }
    }
    let position = |key: &str| keys.iter().position(|known| known == key);
    let mut changes = Vec::new();
    let mut kept = std::collections::BTreeSet::new();
    for member in &live {
        if position(&member.key).map(|at| at as i64) == Some(member.ordinal) {
            kept.insert(member.key.as_str());
        } else {
            changes.push(PartitionMutation::RetireMember {
                domain: stored.name.clone(),
                key: member.key.clone(),
                added_revision: member.added_revision,
                retired_revision: revision,
                retired_at_ms: now_ms,
                reason: None,
            });
        }
    }
    for (ordinal, key) in keys.iter().enumerate() {
        if !kept.contains(key.as_str()) {
            changes.push(PartitionMutation::InsertMember(PartitionMemberRow {
                domain: stored.name.clone(),
                key: key.clone(),
                added_revision: revision,
                ordinal: ordinal as i64,
                added_at_ms: now_ms,
                source: "project".to_owned(),
                retired_revision: None,
                retired_at_ms: None,
                retired_reason: None,
            }));
        }
    }
    Ok(changes)
}

/// Every asset binding row, by asset.
pub(super) fn load_bindings<T: Tx>(tx: &mut T) -> Result<Vec<AssetPartitionRow>> {
    let mut rows: Vec<AssetPartitionRow> = Vec::new();
    loop {
        let after = rows.last().map(|row| row.asset.clone());
        let page = tx.load_asset_partitions(after.as_deref(), MAX_DISCOVERY_PAGE)?;
        let full = page.len() == MAX_DISCOVERY_PAGE as usize;
        rows.extend(page);
        if !full {
            return Ok(rows);
        }
    }
}

/// What the plan base covers of the bindings: each binding and its owner.
pub(super) fn binding_entries(rows: &[AssetPartitionRow]) -> Vec<Json> {
    rows.iter()
        .map(|row| json!([row.asset, row.domain, row.digest, row.managed_by]))
        .collect()
}

/// The values of a binding: its `domain` and `extent`.
fn binding_values(domain: &str, extent: Json, source: &str) -> Vec<Value> {
    let value = |path: &str, value: Json| Value {
        path: path.to_owned(),
        value,
        origin: "derived".to_owned(),
        source: source.to_owned(),
    };
    vec![value("domain", json!(domain)), value("extent", extent)]
}

/// The extent document of a binding's values (`asset_partition.document`).
fn extent_of(values: &[Value]) -> Option<crate::partition::ExtentSpec> {
    serde_json::from_value(value(values, "extent")?.clone()).ok()
}

/// Plan the bindings of the desired flows' partitioned assets against the
/// stored rows.
pub(super) fn plan_bindings(
    desired: &Desired,
    owner: &str,
    rows: &[AssetPartitionRow],
    planned: &mut Vec<Planned>,
) -> Result<()> {
    // asset -> (flow, binding), from the first flow that records it.
    let mut wanted: BTreeMap<&str, (&str, &crate::partition::AssetPartitionSpec)> = BTreeMap::new();
    for flow in &desired.flows {
        for (asset, binding) in &flow.plan.partitions.assets {
            match wanted.get(asset.as_str()) {
                Some((first, earlier)) if *earlier != binding => {
                    return Err(refusal(
                        ASSET_PARTITION_CONFLICT,
                        format!(
                            "asset {asset} is bound to domain {} with extent {} by flow {first} \
                             and to domain {} with extent {} by flow {}; declare it once",
                            earlier.domain,
                            earlier.extent.text(),
                            binding.domain,
                            binding.extent.text(),
                            flow.name
                        ),
                    ));
                }
                Some(_) => {}
                None => {
                    wanted.insert(asset, (&flow.name, binding));
                }
            }
        }
    }
    for (asset, (flow, binding)) in wanted {
        let extent: Json = serde_json::from_str(&binding.extent.text()).expect("extent JSON");
        let values = binding_values(&binding.domain, extent, &format!("flow {flow}"));
        let row = rows.iter().find(|row| row.asset == asset);
        let stored = row
            .map(|row| {
                let extent: Json = serde_json::from_str(&row.document).map_err(|_| {
                    StoreError::Corrupt(format!("document of asset partition {asset}"))
                })?;
                let values = binding_values(&row.domain, extent, "stored");
                Ok::<_, Error>((values_digest(&values), values, row.changed_generation))
            })
            .transpose()?;
        let mut entry = Planned::new(ASSET_ACTION_KIND, asset.to_owned(), values, stored);
        if let Some(row) = row {
            if row.domain != binding.domain {
                return Err(refusal(
                    ASSET_PARTITION_CONFLICT,
                    format!(
                        "asset {asset} is bound to partition domain {} for life; flow {flow} \
                         binds it to {}: give the asset another key",
                        row.domain, binding.domain
                    ),
                ));
            }
            ownership(&mut entry, &row.managed_by, owner, desired)?;
        }
        planned.push(entry);
    }
    Ok(())
}

/// The mutations of the applied binding actions, ascending by asset.
pub(super) fn apply_bindings<T: Tx>(
    tx: &mut T,
    actions: &mut [&CheckedAction],
    owner: &str,
    generation: i64,
) -> Result<Vec<Mutation>> {
    let stale = || {
        refusal(
            "PROJECT_PLAN_STALE",
            "the deployment changed since this plan was computed; plan again",
        )
    };
    actions.sort_by(|a, b| a.name.cmp(&b.name));
    let mut mutations = Vec::new();
    for action in actions.iter() {
        let edited = || {
            refusal(
                "PROJECT_PLAN_DIGEST",
                format!("asset partition {}: the values were edited", action.name),
            )
        };
        let domain = value(&action.values, "domain")
            .and_then(Json::as_str)
            .ok_or_else(edited)?
            .to_owned();
        let spec = crate::partition::AssetPartitionSpec {
            domain,
            extent: extent_of(&action.values).ok_or_else(edited)?,
        };
        let stored = tx.load_asset_partition(&action.name)?;
        let expect_generation = match (action.action.as_str(), &stored) {
            ("create", None) => None,
            ("update" | "adopt", Some(row)) if row.domain == spec.domain => {
                Some(row.changed_generation)
            }
            _ => return Err(stale()),
        };
        mutations.push(Mutation::Partitions(PartitionMutation::PutAssetPartition {
            expect_generation,
            row: AssetPartitionRow {
                asset: action.name.clone(),
                domain: spec.domain.clone(),
                digest: spec.digest(),
                document: spec.extent.text(),
                managed_by: owner.to_owned(),
                changed_generation: generation,
            },
        }));
    }
    Ok(mutations)
}
