//! Closed ordinary selector contract. These pure decisions carry no store authority.
use crate::{Error, value};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Content identity of {kind: DIRECT_PATH_BRANCH_V1, output_name: result}.
pub const CONTRACT: &str =
    "contract:sha256:aa5321909f6d1e9aa8d1bfe43c28dadf4583f97d0ffb30ebc839d083618e1af3";

pub fn selector(task: &Value) -> Result<bool, Error> {
    let Some(contract) = task.get("branch_contract_id").filter(|v| !v.is_null()) else {
        return Ok(false);
    };
    if contract != CONTRACT {
        return Err(Error("UNSUPPORTED_BRANCH_CONTRACT"));
    }
    let outputs = task["outputs"]
        .as_array()
        .ok_or(Error("INVALID_BRANCH_CONTRACT"))?;
    if !outputs
        .iter()
        .any(|output| output["name"] == "result" && output["codec"] == "json")
    {
        return Err(Error("INVALID_BRANCH_CONTRACT"));
    }
    Ok(true)
}

/// Complete output validation precedes deriving any skip. Null and absent are
/// not empty selection; only an explicitly present empty list chooses no paths.
pub fn choices<'a>(
    output: &'a Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<BTreeSet<&'a str>, Error> {
    let mut result = BTreeSet::new();
    let values: Vec<&Value> = match output["tag"].as_str() {
        Some("text") => vec![output],
        Some("list") => {
            value::exact_fields(
                output
                    .as_object()
                    .ok_or(Error("INVALID_BRANCH_SELECTION"))?,
                &["tag", "items"],
            )?;
            let items = output["items"]
                .as_array()
                .ok_or(Error("INVALID_BRANCH_SELECTION"))?;
            charge(items.len().checked_mul(16).ok_or(Error("RESOURCE_LIMIT"))?)?;
            items.iter().collect()
        }
        _ => return Err(Error("INVALID_BRANCH_SELECTION")),
    };
    for item in values {
        value::exact_fields(
            item.as_object().ok_or(Error("INVALID_BRANCH_SELECTION"))?,
            &["tag", "value"],
        )
        .map_err(|_| Error("INVALID_BRANCH_SELECTION"))?;
        if item["tag"] != "text" {
            return Err(Error("INVALID_BRANCH_SELECTION"));
        }
        let path = item["value"]
            .as_str()
            .ok_or(Error("INVALID_BRANCH_SELECTION"))?;
        charge(path.len().checked_add(32).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if !result.insert(path) {
            return Err(Error("INVALID_BRANCH_SELECTION"));
        }
    }
    Ok(result)
}

pub struct BranchGraph<'a> {
    children: BTreeMap<&'a str, BTreeSet<&'a str>>,
    parents: BTreeMap<&'a str, BTreeSet<&'a str>>,
}

impl<'a> BranchGraph<'a> {
    /// The caller first admits the native acyclic Definition.
    pub fn new(
        definition: &'a Value,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let mut graph = Self {
            children: BTreeMap::new(),
            parents: BTreeMap::new(),
        };
        for edge in definition["payload"]["edges"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            let from = edge["from_task"].as_str().ok_or(Error("INVALID_RECORD"))?;
            let to = edge["to_task"].as_str().ok_or(Error("INVALID_RECORD"))?;
            charge(
                from.len()
                    .checked_add(to.len())
                    .and_then(|n| n.checked_add(128))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            graph.children.entry(from).or_default().insert(to);
            graph.parents.entry(to).or_default().insert(from);
        }
        Ok(graph)
    }

    pub fn descendants(
        &self,
        selector: &str,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<BTreeSet<&'a str>, Error> {
        self.reachable(
            self.children.get(selector).into_iter().flatten().copied(),
            charge,
        )
    }

    fn reachable(
        &self,
        roots: impl IntoIterator<Item = &'a str>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<BTreeSet<&'a str>, Error> {
        let mut seen = BTreeSet::new();
        let mut pending = Vec::new();
        for path in roots {
            charge(path.len() + 64)?;
            pending.push(path);
        }
        while let Some(path) = pending.pop() {
            charge(path.len() + 32)?;
            if seen.insert(path) {
                for child in self.children.get(path).into_iter().flatten() {
                    charge(child.len() + 64)?;
                    pending.push(child);
                }
            }
        }
        Ok(seen)
    }

    pub fn skips(
        &self,
        selector: &str,
        selected: &BTreeSet<&str>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<BTreeSet<&'a str>, Error> {
        let direct = self
            .children
            .get(selector)
            .ok_or(Error("INVALID_BRANCH_CONTRACT"))?;
        if selected.iter().any(|path| !direct.contains(path)) {
            return Err(Error("INVALID_BRANCH_SELECTION"));
        }
        let kept = self.reachable(
            direct.iter().filter(|p| selected.contains(**p)).copied(),
            charge,
        )?;
        let mut skipped = BTreeSet::new();
        for &path in direct {
            if !selected.contains(path) && !kept.contains(path) {
                charge(path.len().checked_add(64).ok_or(Error("RESOURCE_LIMIT"))?)?;
                skipped.insert(path);
            }
        }
        // A descendant with another live incoming path is a shared join. Nested
        // selectors therefore cannot erase the other selected outer branch.
        loop {
            let mut added = false;
            for (&path, parents) in &self.parents {
                charge(
                    parents
                        .len()
                        .checked_mul(32)
                        .and_then(|n| n.checked_add(path.len()))
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                if !kept.contains(path)
                    && !skipped.contains(path)
                    && parents.iter().all(|p| skipped.contains(p))
                {
                    charge(path.len().checked_add(64).ok_or(Error("RESOURCE_LIMIT"))?)?;
                    skipped.insert(path);
                    added = true;
                }
            }
            if !added {
                break;
            }
        }
        Ok(skipped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn closed_contract_identity_is_independently_reconstructed() {
        let p = crate::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        assert_eq!(
            crate::identity::content_id(
                "contract",
                &json!({"kind":"DIRECT_PATH_BRANCH_V1","output_name":"result"}),
                p.limits
            )
            .unwrap(),
            CONTRACT
        );
    }

    #[test]
    fn shared_descendant_and_outside_live_parent_survive_nested_exclusion() {
        let edges = [
            ("selector", "a"),
            ("selector", "b"),
            ("a", "join"),
            ("b", "join"),
            ("b", "exclusive"),
            ("exclusive", "outside_join"),
            ("other", "outside_join"),
        ];
        let definition =
            json!({"payload":{"edges":edges.map(|(a,b)| json!({"from_task":a,"to_task":b}))}});
        let graph = BranchGraph::new(&definition, &mut |_| Ok(())).unwrap();
        assert_eq!(
            graph
                .skips("selector", &BTreeSet::from(["a"]), &mut |_| Ok(()))
                .unwrap(),
            BTreeSet::from(["b", "exclusive"])
        );
        assert_eq!(
            graph
                .skips("selector", &BTreeSet::new(), &mut |_| Ok(()))
                .unwrap(),
            BTreeSet::from(["a", "b", "exclusive", "join"])
        );
        assert_eq!(
            graph.skips("selector", &BTreeSet::from(["join"]), &mut |_| Ok(())),
            Err(Error("INVALID_BRANCH_SELECTION"))
        );
    }

    #[test]
    fn refusal_does_not_mutate_candidate_and_preserves_meter_cause() {
        let selection =
            json!({"tag":"list","items":[{"tag":"text","value":"a"},{"tag":"text","value":"b"}]});
        let before = selection.clone();
        assert_eq!(
            choices(&selection, &mut |_| Err(Error("ARTIFACT_DEADLINE"))),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(selection, before);
    }
}
