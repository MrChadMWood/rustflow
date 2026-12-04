//! Native immutable asset registry/candidate inspection; no provider execution.
use super::{Output, Success};
use flow_model::{Error, asset, command, json, value};
use serde_json::json as object;
use std::{ffi::OsString, io::Read, path::PathBuf};

#[cfg(feature = "operator-sqlite-exact-upstream")]
mod exact_upstream;

pub fn execute(arguments: &[OsString]) -> Result<Output, Error> {
    #[cfg(feature = "operator-sqlite-exact-upstream")]
    if arguments.first().is_some_and(|arg| arg == "exact-upstream") {
        return exact_upstream::execute(&arguments[1..]);
    }
    if arguments
        .first()
        .and_then(|value| value.to_str())
        .is_some_and(|action| {
            matches!(
                action,
                "capture" | "activate-policy" | "prepare-publication" | "accept" | "published"
            )
        })
    {
        return super::publication::execute(arguments).map(|success| Output {
            success,
            output_limit: None,
        });
    }
    let mut args = arguments.iter();
    let action = args
        .next()
        .and_then(|s| s.to_str())
        .ok_or(Error("INVALID_ARGUMENTS"))?;
    if !matches!(
        action,
        "seal"
            | "register"
            | "materialize"
            | "inspect"
            | "list"
            | "map"
            | "time-axis"
            | "time-window"
            | "monthly-windows"
            | "completeness"
            | "repair-evidence"
            | "freshness"
            | "dependencies"
            | "impact"
            | "output-impact"
            | "resolve"
            | "alias"
            | "external"
            | "declare-source"
            | "view"
            | "graph"
    ) {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let subject = if action == "list" {
        None
    } else {
        Some(args.next().ok_or(Error("INVALID_ARGUMENTS"))?)
    };
    let (mut profile, mut workspace, mut intent, mut after, mut limit) =
        (None, None, None, None, None);
    let mut candidate = false;
    let mut mapping_relation = None;
    let mut output_name = None;
    while let Some(flag) = args.next() {
        if flag == "--profile" && profile.is_none() {
            profile = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--workspace" && workspace.is_none() && action != "seal" {
            workspace = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--intent"
            && intent.is_none()
            && matches!(
                action,
                "register" | "materialize" | "alias" | "external" | "declare-source" | "view"
            )
        {
            intent = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?
                    .to_owned(),
            );
        } else if flag == "--output" && output_name.is_none() && action == "output-impact" {
            output_name = Some(
                args.next()
                    .and_then(|value| value.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?
                    .to_owned(),
            );
        } else if flag == "--mapping-relation"
            && mapping_relation.is_none()
            && matches!(action, "impact" | "output-impact")
        {
            mapping_relation = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?
                    .to_owned(),
            );
        } else if flag == "--candidate-profile" && !candidate {
            candidate = true;
        } else if flag == "--after" && after.is_none() && action == "list" {
            after = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .filter(|s| s.len() <= 256)
                    .ok_or(Error("INVALID_ARGUMENTS"))?
                    .to_owned(),
            );
        } else if flag == "--limit" && limit.is_none() && action == "list" {
            limit = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .and_then(|s| s.parse::<usize>().ok())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            );
        } else {
            return Err(Error("INVALID_ARGUMENTS"));
        }
    }
    let profile = flow_inspect::profile::load(
        flow_runtime::source::open_regular(&profile.ok_or(Error("PROFILE_REQUIRED"))?)?,
        candidate,
    )?;
    let data = if matches!(
        action,
        "inspect" | "list" | "dependencies" | "impact" | "output-impact" | "resolve" | "graph"
    ) {
        let snapshot =
            flow_store::Snapshot::open(&workspace.ok_or(Error("WORKSPACE_REQUIRED"))?, &profile)?;
        if action == "graph" {
            snapshot.source_asset_graph(
                subject
                    .and_then(|value| value.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            )?
        } else if action == "resolve" {
            snapshot.resolve_asset_binding(
                subject
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            )?
        } else if action == "output-impact" {
            snapshot.native_output_impact(
                subject
                    .and_then(|value| value.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
                output_name.as_deref().ok_or(Error("INVALID_ARGUMENTS"))?,
                mapping_relation.as_deref(),
            )?
        } else if action == "impact" {
            snapshot.materialization_impact(
                subject
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
                mapping_relation.as_deref(),
            )?
        } else if action == "dependencies" {
            snapshot.materialization_dependencies(
                subject
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            )?
        } else if action == "inspect" {
            snapshot.asset_record(
                subject
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            )?
        } else {
            snapshot.asset_records(after.as_deref(), limit.ok_or(Error("PAGE_LIMIT_REQUIRED"))?)?
        }
    } else {
        let mut bytes = Vec::new();
        flow_runtime::source::open_regular(&PathBuf::from(
            subject.ok_or(Error("INVALID_ARGUMENTS"))?,
        ))?
        .take(profile.limits.bytes as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("READ_FAILED"))?;
        if bytes.len() > profile.limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let input = json::parse(&bytes, profile.limits)?;
        if matches!(action, "alias" | "external" | "declare-source" | "view") {
            let workspace = workspace.ok_or(Error("WORKSPACE_REQUIRED"))?;
            let intent = intent.ok_or(Error("INTENT_REQUIRED"))?;
            let proposal = {
                let snapshot = flow_store::Snapshot::open(&workspace, &profile)?;
                if action == "view" {
                    snapshot.view_asset_proposal(&intent, &input)?
                } else if action == "declare-source" {
                    snapshot.source_asset_declaration_proposal(&intent, &input)?
                } else if action == "alias" {
                    snapshot.virtual_alias_proposal(&intent, &input)?
                } else {
                    snapshot.external_asset_proposal(&intent, &input)?
                }
            };
            let receipt = if let Some(receipt) = proposal.original_receipt() {
                receipt.clone()
            } else {
                let mut final_receipt = None;
                // Four bounded ordinary registry operations, never one outer
                // operation whose first commit handoff would unmeter later work.
                for (member_intent, record) in proposal.members() {
                    let mut store = flow_store::Store::open(&workspace, &profile)?;
                    let owner = store.stamp();
                    if owner.incarnation != proposal.incarnation() {
                        return Err(Error(if action == "alias" {
                            "ALIAS_SCOPE_CHANGED"
                        } else {
                            "EXTERNAL_SCOPE_CHANGED"
                        }));
                    }
                    final_receipt =
                        Some(store.register_asset_record(&owner, member_intent, record)?);
                }
                final_receipt.ok_or(Error(if action == "alias" {
                    "INVALID_ALIAS_REQUEST"
                } else {
                    "INVALID_EXTERNAL_ASSET_REQUEST"
                }))?
            };
            proposal.into_reply(receipt)?
        } else if matches!(
            action,
            "map"
                | "time-axis"
                | "time-window"
                | "monthly-windows"
                | "completeness"
                | "freshness"
                | "repair-evidence"
        ) {
            let snapshot = flow_store::Snapshot::open(
                &workspace.ok_or(Error("WORKSPACE_REQUIRED"))?,
                &profile,
            )?;
            if action == "map" {
                snapshot.map_partitions(&input)?
            } else if action == "time-axis" {
                snapshot.resolve_time_axis(&input)?
            } else if action == "time-window" {
                snapshot.partition_time_window(&input)?
            } else if action == "monthly-windows" {
                snapshot.monthly_calendar_windows(&input)?
            } else if action == "freshness" {
                snapshot.partition_freshness(&input)?
            } else if action == "repair-evidence" {
                value::exact_fields(
                    input
                        .as_object()
                        .ok_or(Error("INVALID_REPAIR_EVIDENCE_REQUEST"))?,
                    &["coverage", "member_index"],
                )?;
                let member = input["member_index"]
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or(Error("INVALID_REPAIR_EVIDENCE_REQUEST"))?;
                snapshot.repair_member_evidence(&input["coverage"], member)?
            } else {
                snapshot.partition_completeness(&input)?
            }
        } else if action == "seal" {
            value::exact_fields(
                input.as_object().ok_or(Error("INVALID_ASSET_RECORD"))?,
                &["record_type", "payload"],
            )?;
            asset::AssetPayload::parse(
                input["record_type"]
                    .as_str()
                    .ok_or(Error("INVALID_ASSET_RECORD"))?,
                &input["payload"],
                profile.limits,
            )?
            .record(profile.limits)?
        } else {
            if action == "register" {
                asset::parse_record(&input, profile.limits)?;
            } else {
                value::exact_fields(
                    input
                        .as_object()
                        .ok_or(Error("INVALID_MATERIALIZATION_REQUEST"))?,
                    &["asset_binding_id", "producer_command_id", "metadata"],
                )?;
                asset::content_ref(
                    input["asset_binding_id"]
                        .as_str()
                        .ok_or(Error("INVALID_MATERIALIZATION_REQUEST"))?,
                    "asset_binding",
                )?;
                if !input["producer_command_id"]
                    .as_str()
                    .is_some_and(|id| flow_model::identity::is_event_id("command", id))
                {
                    return Err(Error("INVALID_MATERIALIZATION_REQUEST"));
                }
                value::validate(&input["metadata"], profile.limits)?;
            }
            let intent = intent.ok_or(Error("INTENT_REQUIRED"))?;
            if !flow_model::identity::is_event_id("command", &intent) {
                return Err(Error("INVALID_INTENT"));
            }
            let mut store =
                flow_store::Store::open(&workspace.ok_or(Error("WORKSPACE_REQUIRED"))?, &profile)?;
            let owner = store.stamp();
            if action == "register" {
                object!({"receipt":store.register_asset_record(&owner, &intent, &input)?,"native_checks":"NOT_RUN","publication":"NOT_PUBLISHED"})
            } else {
                store.record_asset_materialization(
                    &owner,
                    &intent,
                    input["asset_binding_id"]
                        .as_str()
                        .ok_or(Error("INVALID_MATERIALIZATION_REQUEST"))?,
                    input["producer_command_id"]
                        .as_str()
                        .ok_or(Error("INVALID_MATERIALIZATION_REQUEST"))?,
                    &input["metadata"],
                )?
            }
        }
    };
    if flow_model::identity::canonical(&data, profile.limits)?.len() > profile.query_bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(Output {
        success: Success {
            data,
            outcomes: command::no_domain_outcomes(),
        },
        output_limit: (action == "repair-evidence").then_some(profile.query_bytes),
    })
}
