//! Verify an explicit earlier publication against a currently supplied receipt.
use super::{
    MemberKind, PageKind, catalog,
    postgres_archive_retention::{open, root_path},
};
use crate::private_operator_config::read_private_config;
use flow_inspect::header::read_bounded;
use flow_model::{Error, identity::blob_digest, native_history::ObjectPin, native_task::valid_key};
use serde_json::{Value, json};
use std::path::Path;

const UNAVAILABLE: Error = Error("CATALOG_RETAINED_ANCESTRY_UNAVAILABLE");

pub(super) fn link(
    destination: &Path,
    pin_file: &Path,
    input: &str,
    current: &Value,
) -> Result<Value, Error> {
    if !valid_key(input) || current["parent"]["capture"].is_null() {
        return Err(UNAVAILABLE);
    }
    let pin: ObjectPin = read_private_config(pin_file, rustix::process::geteuid().as_raw(), 1024)
        .map_err(|_| UNAVAILABLE)?;
    let generation = pin
        .path
        .strip_prefix("generations/")
        .and_then(|s| s.strip_suffix("/root.json"))
        .ok_or(UNAVAILABLE)?;
    if root_path(generation).as_deref() != Some(pin.path.as_str()) {
        return Err(UNAVAILABLE);
    }
    let destination = destination.canonicalize().map_err(|_| UNAVAILABLE)?;
    let (file, _) = open(&destination.join(&pin.path)).map_err(|_| UNAVAILABLE)?;
    let bytes = read_bounded(file, catalog::MAX_PAGE_BYTES).map_err(|_| UNAVAILABLE)?;
    if bytes.len() as u64 != pin.size || blob_digest(&bytes) != pin.sha256 {
        return Err(UNAVAILABLE);
    }
    let root: Value = serde_json::from_slice(&bytes).map_err(|_| UNAVAILABLE)?;
    let run = &current["root"]["run"];
    let [range] = root["indexes"]["run"]
        .as_array()
        .ok_or(UNAVAILABLE)?
        .as_slice()
    else {
        return Err(UNAVAILABLE);
    };
    if root["format"] != catalog::FORMAT
        || root["generation"] != generation
        || root["mode"] != "export"
        || root["native"]["cut_kind"] != "selected-native-sha256"
        || root["native"]["workspace"] != current["deployment"]["namespace"]
        || root["native"]["incarnation"] != current["deployment"]["incarnation"]
        || !root["observation"].is_null()
        || root["archives"] != json!([])
        || root["indexes"]["asset"] != json!([])
        || range["first"] != *run
        || range["last"] != *run
    {
        return Err(UNAVAILABLE);
    }
    let read_page = |kind, reference| {
        let path = catalog::member_path(generation, MemberKind::Page, reference)?;
        let (file, _) = open(&destination.join(path))?;
        catalog::read_page(file, generation, kind, reference)
    };
    let index = read_page(PageKind::RunIndex, &range["ref"]).map_err(|_| UNAVAILABLE)?;
    let [row] = index.as_array().ok_or(UNAVAILABLE)?.as_slice() else {
        return Err(UNAVAILABLE);
    };
    let detail = read_page(PageKind::RunDetail, &row["detail"]).map_err(|_| UNAVAILABLE)?;
    let prior = &detail["ordinary_ancestry"];
    let prior_nodes = prior["nodes"].as_array().ok_or(UNAVAILABLE)?;
    let current_nodes = current["nodes"].as_array().ok_or(UNAVAILABLE)?;
    let current_edges = current["edges"].as_array().ok_or(UNAVAILABLE)?;
    let task = &prior["root"]["task"];
    let prior_root = prior_nodes.first().ok_or(UNAVAILABLE)?;
    if row["id"] != *run
        || detail["id"] != *run
        || prior["root"]["run"] != *run
        || prior["root"]["revision"] != current["root"]["revision"]
        || prior["deployment"] != current["deployment"]
        || prior["parent"] != current["parent"]
        || prior_root["task"] != *task
        || !current_nodes.contains(prior_root)
        || !current_edges.iter().any(|edge| {
            edge["consumer"] == current["root"]["task"]
                && edge["upstream_scope"] == "target"
                && edge["input"] == input
                && edge["upstream"] == *task
        })
    {
        return Err(UNAVAILABLE);
    }
    let mut receipts = prior_nodes
        .iter()
        .map(|node| {
            let task = node["task"]
                .as_str()
                .filter(|task| valid_key(task))
                .ok_or(UNAVAILABLE)?;
            Ok((
                task,
                json!([
                    prior["root"]["revision"],
                    task,
                    node["commit"],
                    node["outcome"],
                    "Succeeded"
                ]),
            ))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    receipts.sort_unstable_by_key(|(task, _)| *task);
    let selection = json!([
        "rustflow.sqlite-accepted-catalog/1",
        prior["deployment"],
        detail,
        receipts
            .into_iter()
            .map(|(_, receipt)| receipt)
            .collect::<Vec<_>>(),
        [],
        []
    ]);
    let bytes = serde_json::to_vec(&selection).map_err(|_| UNAVAILABLE)?;
    if root["native"]["read_cut"] != &blob_digest(&bytes)[7..] {
        return Err(UNAVAILABLE);
    }
    Ok(json!({"root":pin,"input":input}))
}
