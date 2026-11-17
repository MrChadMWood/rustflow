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
        let mut skipped: BTreeSet<_> = direct
            .iter()
            .filter(|p| !selected.contains(**p) && !kept.contains(**p))
            .copied()
            .collect();
        // A descendant with another live incoming path is a shared join. Nested
        // selectors therefore cannot erase the other selected outer branch.
        loop {
            let mut added = false;
            for (&path, parents) in &self.parents {
                charge(path.len() + parents.len() * 32)?;
                if !kept.contains(path)
                    && !skipped.contains(path)
                    && parents.iter().all(|p| skipped.contains(p))
                {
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
