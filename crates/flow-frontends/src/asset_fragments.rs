//! Merge only the declared fragment sections, preserving original YAML nodes.
use crate::{
    asset_authoring::{at_key, conflicting_keys, fail, fields},
    document::{Entry, Error, Kind, Node},
    typed_scalar::{Budget, Scalar},
};
use std::collections::{BTreeMap, btree_map::Entry as Slot};

const MAX_FRAGMENTS: usize = 64;
const SECTIONS: &[&str] = &["producers", "partition_predecessors"];
const MAPPING: &str = "mapping_relation_id";

pub(crate) fn merge(root: &mut Node, budget: &mut Budget) -> Result<(), Error> {
    let Kind::Map(root) = &mut root.kind else {
        return Ok(());
    };
    let Some(mut fragments) = root.remove("fragments") else {
        return Ok(());
    };
    let Kind::List(items) = &mut fragments.node.kind else {
        return Err(at_key(&fragments, "YAML_EXPECTED_SEQUENCE"));
    };
    if items.is_empty() || items.len() > MAX_FRAGMENTS {
        return Err(at_key(&fragments, "RESOURCE_LIMIT"));
    }
    // A bare sequence member can lack a lexical range. The container key is
    // still a real anchor even after its entry has been detached from the root.
    let fragment_error = |mut error: Error| {
        if error.at.is_none() {
            let mut anchor = fragments.key_origin.clone();
            anchor.form = "KEY_ANCHOR";
            error.at = Some(Box::new(anchor));
        }
        error
    };
    for item in std::mem::take(items) {
        budget
            .charge(1)
            .map_err(|code| fragment_error(fail(&item, code)))?;
        if fields(&item, SECTIONS, &[])
            .map_err(fragment_error)?
            .is_empty()
        {
            return Err(fragment_error(fail(&item, "YAML_REQUIRED_FIELD")));
        }
        let Kind::Map(sections) = item.kind else {
            unreachable!("fields accepted a non-mapping")
        };
        for (name, mut section) in sections {
            let incoming = std::mem::take(mapping(&mut section)?);
            let merge_groups = name == "partition_predecessors";
            let target = root.entry(name).or_insert(section);
            let target = mapping(target)?;
            for (key, entry) in incoming {
                debit(budget, &key, &entry)?;
                match target.entry(key) {
                    Slot::Vacant(slot) => {
                        slot.insert(entry);
                    }
                    Slot::Occupied(mut slot) if merge_groups => {
                        merge_group(slot.get_mut(), entry, budget)?;
                    }
                    Slot::Occupied(slot) => {
                        return Err(conflicting_keys(slot.get(), &entry, "YAML_DUPLICATE_KEY"));
                    }
                }
            }
        }
    }
    Ok(())
}

fn mapping(entry: &mut Entry) -> Result<&mut BTreeMap<String, Entry>, Error> {
    if !matches!(entry.node.kind, Kind::Map(_)) {
        return Err(at_key(entry, "YAML_EXPECTED_MAPPING"));
    }
    let Kind::Map(entries) = &mut entry.node.kind else {
        unreachable!("checked mapping")
    };
    Ok(entries)
}

fn debit(budget: &mut Budget, key: &str, entry: &Entry) -> Result<(), Error> {
    budget
        .charge(key.len() + 1)
        .map_err(|code| at_key(entry, code))
}

fn merge_group(first: &mut Entry, mut second: Entry, budget: &mut Budget) -> Result<(), Error> {
    let first = mapping(first)?;
    let second = mapping(&mut second)?;
    // A generated complete declaration may repeat other fields. Check the
    // exact pin first so that those repetitions cannot mask the pin conflict.
    if let (Some(left), Some(right)) = (first.get(MAPPING), second.get(MAPPING)) {
        let left_id = mapping_id(&left.node)?;
        let right_id = mapping_id(&right.node)?;
        if left_id != right_id {
            let mut error = fail(&right.node, "CONFLICTING_PREDECESSOR_MAPPING");
            error.first = left.node.origin.clone().map(Box::new);
            error.conflicting_values = Some(Box::new([left_id.to_owned(), right_id.to_owned()]));
            return Err(error);
        }
        // The same exact pin can accompany disjoint fields without replacing it.
        second.remove(MAPPING);
    }
    for (key, entry) in std::mem::take(second) {
        debit(budget, &key, &entry)?;
        match first.entry(key) {
            Slot::Vacant(slot) => {
                slot.insert(entry);
            }
            Slot::Occupied(slot) => {
                return Err(conflicting_keys(slot.get(), &entry, "YAML_DUPLICATE_KEY"));
            }
        }
    }
    Ok(())
}

fn mapping_id(node: &Node) -> Result<&str, Error> {
    let Kind::Scalar(Scalar::Text(id)) = &node.kind else {
        return Err(fail(node, "YAML_EXPECTED_TEXT"));
    };
    flow_model::asset::content_ref(id, "partition_mapping").map_err(|error| fail(node, error.0))?;
    Ok(id)
}
