//! Public local publication journey; native store owns all consequential gates.
use super::Success;
use flow_model::{
    Error, asset::SourceAssetRequest, command, identity, json,
    publication_policy::PublicationPolicy, value,
};
use std::{ffi::OsString, path::PathBuf};

enum CaptureRequest {
    Explicit(SourceAssetRequest),
    Declared {
        source: String,
        key: flow_model::asset::AssetKey,
    },
}

impl CaptureRequest {
    fn parse(input: &serde_json::Value, limits: flow_model::Limits) -> Result<Self, Error> {
        if input.as_object().is_some_and(|fields| {
            fields.len() == 2
                && fields.contains_key("key")
                && fields.contains_key("source_command_id")
        }) {
            let source = input["source_command_id"]
                .as_str()
                .filter(|id| identity::is_event_id("command", id))
                .ok_or(Error("INVALID_SOURCE_ASSET_REQUEST"))?
                .to_owned();
            let key: flow_model::asset::AssetKey = serde_json::from_value(input["key"].clone())
                .map_err(|_| Error("INVALID_SOURCE_ASSET_REQUEST"))?;
            flow_model::asset::AssetPayload::Key(key.clone()).record(limits)?;
            Ok(Self::Declared { source, key })
        } else {
            Ok(Self::Explicit(SourceAssetRequest::parse(input, limits)?))
        }
    }
}

pub fn execute(arguments: &[OsString]) -> Result<Success, Error> {
    let mut args = arguments.iter();
    let action = args
        .next()
        .and_then(|value| value.to_str())
        .ok_or(Error("INVALID_ARGUMENTS"))?;
    let subject = if action == "published" {
        None
    } else {
        Some(args.next().ok_or(Error("INVALID_ARGUMENTS"))?)
    };
    let (mut profile, mut workspace, mut intent) = (None, None, None);
    let mut candidate = false;
    let (mut limit, mut after, mut head, mut coordinate) = (None, None, None, None);
    let mut at = None;
    while let Some(flag) = args.next() {
        if flag == "--profile" && profile.is_none() {
            profile = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--workspace" && workspace.is_none() {
            workspace = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--intent" && intent.is_none() && action != "published" {
            intent = Some(
                args.next()
                    .and_then(|value| value.to_str())
                    .ok_or(Error("INVALID_INTENT"))?
                    .to_owned(),
            );
        } else if flag == "--limit" && limit.is_none() && action == "published" {
            limit = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .filter(|s| {
                        !s.is_empty()
                            && !s.starts_with('0')
                            && s.bytes().all(|b| b.is_ascii_digit())
                    })
                    .and_then(|s| s.parse::<usize>().ok())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            );
        } else if flag == "--after" && after.is_none() && action == "published" {
            after = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            );
        } else if flag == "--coordinate" && coordinate.is_none() && action == "published" {
            coordinate = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("PUBLICATION_SELECTOR"))?,
            );
        } else if flag == "--at" && at.is_none() && action == "published" {
            at = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("PUBLICATION_SELECTOR"))?,
            );
        } else if flag == "--head" && head.is_none() && action == "published" {
            head = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            );
        } else if flag == "--candidate-profile" && !candidate {
            candidate = true;
        } else {
            return Err(Error("INVALID_ARGUMENTS"));
        }
    }
    if at.is_some() && head.is_some() {
        return Err(Error("PUBLICATION_SELECTOR"));
    }
    let lookup = match coordinate {
        Some(id) if limit.is_none() && after.is_none() => Some(match at {
            Some(event) => flow_store::PublicationLookup::at_acceptance(id, event)?,
            None => flow_store::PublicationLookup::new(id, head)?,
        }),
        Some(_) => return Err(Error("PUBLICATION_SELECTOR")),
        None => None,
    };
    let page = match limit {
        Some(limit) => Some(match at {
            Some(event) => flow_store::PublicationPage::at_acceptance(limit, after, event)?,
            None => flow_store::PublicationPage::new(limit, after, head)?,
        }),
        None if after.is_some() || ((head.is_some() || at.is_some()) && lookup.is_none()) => {
            return Err(Error("PUBLICATION_SELECTOR"));
        }
        None => None,
    };
    let profile = flow_inspect::profile::load(
        flow_runtime::source::open_regular(&profile.ok_or(Error("PROFILE_REQUIRED"))?)?,
        candidate,
    )?;
    let workspace = workspace.ok_or(Error("WORKSPACE_REQUIRED"))?;
    let data = if action == "published" {
        let snapshot = flow_store::Snapshot::open(&workspace, &profile)?;
        if let Some(lookup) = lookup {
            snapshot.publication_binding(&lookup)?
        } else {
            match page {
                Some(page) => snapshot.publication_page(&page)?,
                None => snapshot.publication()?,
            }
        }
    } else {
        let intent = intent.ok_or(Error("INTENT_REQUIRED"))?;
        if !identity::is_event_id("command", &intent) {
            return Err(Error("INVALID_INTENT"));
        }
        if action == "accept" {
            let id = subject
                .and_then(|value| value.to_str())
                .ok_or(Error("INVALID_ARGUMENTS"))?;
            flow_model::asset::content_ref(id, "candidate")?;
            let mut store = flow_store::Store::open(&workspace, &profile)?;
            let owner = store.stamp();
            store.accept_publication(&owner, &intent, id)?
        } else {
            let raw = flow_inspect::header::read_bounded(
                flow_runtime::source::open_regular(&PathBuf::from(
                    subject.ok_or(Error("INVALID_ARGUMENTS"))?,
                ))?,
                profile.limits.bytes,
            )?;
            let input = json::parse(&raw, profile.limits)?;
            match action {
                "capture" => {
                    let request = CaptureRequest::parse(&input, profile.limits)?;
                    let mut store = flow_store::Store::open(&workspace, &profile)?;
                    let owner = store.stamp();
                    match request {
                        CaptureRequest::Declared { source, key } => store
                            .materialize_declared_source_asset(&owner, &intent, &source, &key)?,
                        CaptureRequest::Explicit(request) => {
                            store.materialize_source_asset(&owner, &intent, &request)?
                        }
                    }
                }
                "activate-policy" => {
                    if input.get("materialization").is_some() {
                        value::exact_fields(
                            input
                                .as_object()
                                .ok_or(Error("INVALID_PUBLICATION_REQUEST"))?,
                            &["expected_parent", "materialization", "check_contract"],
                        )?;
                        let parent = input["expected_parent"]
                            .as_str()
                            .filter(|id| identity::is_event_id("acceptance", id))
                            .ok_or(Error("INVALID_PUBLICATION_EVENT"))?;
                        let materialized = input["materialization"]
                            .as_str()
                            .ok_or(Error("INVALID_PUBLICATION_REQUEST"))?;
                        let contract = input["check_contract"]
                            .as_str()
                            .ok_or(Error("INVALID_PUBLICATION_REQUEST"))?;
                        flow_model::asset::content_ref(materialized, "materialization")?;
                        flow_model::asset::content_ref(contract, "contract")?;
                        let mut store = flow_store::Store::open(&workspace, &profile)?;
                        let owner = store.stamp();
                        store.activate_materialization_policy(
                            &owner,
                            &intent,
                            parent,
                            materialized,
                            contract,
                        )?
                    } else {
                        value::exact_fields(
                            input
                                .as_object()
                                .ok_or(Error("INVALID_PUBLICATION_REQUEST"))?,
                            &["expected_parent", "policy"],
                        )?;
                        let parent = input["expected_parent"]
                            .as_str()
                            .filter(|id| identity::is_event_id("acceptance", id))
                            .ok_or(Error("INVALID_PUBLICATION_EVENT"))?;
                        let policy = PublicationPolicy::parse(&input["policy"], profile.limits)?;
                        let mut store = flow_store::Store::open(&workspace, &profile)?;
                        let owner = store.stamp();
                        store.activate_publication_policy(&owner, &intent, parent, &policy)?
                    }
                }
                "prepare-publication" => {
                    value::exact_fields(
                        input
                            .as_object()
                            .ok_or(Error("INVALID_PUBLICATION_REQUEST"))?,
                        &["expected_parent", "materializations", "removals"],
                    )?;
                    let parent = input["expected_parent"]
                        .as_str()
                        .filter(|id| identity::is_event_id("acceptance", id))
                        .ok_or(Error("INVALID_PUBLICATION_EVENT"))?;
                    let mut puts: Vec<String> =
                        serde_json::from_value(input["materializations"].clone())
                            .map_err(|_| Error("INVALID_PUBLICATION_REQUEST"))?;
                    let mut removes: Vec<String> =
                        serde_json::from_value(input["removals"].clone())
                            .map_err(|_| Error("INVALID_PUBLICATION_REQUEST"))?;
                    for id in &puts {
                        flow_model::asset::content_ref(id, "materialization")?;
                    }
                    for id in &removes {
                        flow_model::asset::content_ref(id, "asset_coordinate")?;
                    }
                    puts.sort();
                    removes.sort();
                    let mut store = flow_store::Store::open(&workspace, &profile)?;
                    let owner = store.stamp();
                    store.prepare_publication(&owner, &intent, parent, &puts, &removes)?
                }
                _ => return Err(Error("INVALID_ARGUMENTS")),
            }
        }
    };
    // Same data shape and predicate already admitted by each native mutation
    // before COMMIT. Inspection has its own aggregate response admission.
    if identity::canonical(&data, profile.limits)?.len() > profile.query_bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut outcomes = command::no_domain_outcomes();
    if let Some(verdict) = data["checks"].as_str() {
        outcomes["checks"] = verdict.into();
    }
    outcomes["publication"] = if data["scope"] == "ASSET_PUBLICATION" {
        "PUBLISHED"
    } else if matches!(data["checks"].as_str(), Some("FAIL" | "ERROR" | "NOT_RUN")) {
        "BLOCKED"
    } else {
        "NOT_PUBLISHED"
    }
    .into();
    Ok(Success { data, outcomes })
}
