//! Conservative exact-revision coverage matching. Native acceptance and data
//! proofs belong to the store; this pure result is not a certificate or grant.
use flow_model::{
    Error, asset::DeploymentScope, partition::PinnedSpace, release::PublishedBinding,
};
use serde_json::Value;
use std::collections::BTreeMap;

pub struct Coverage<'a> {
    pub covered: Vec<(usize, &'a PublishedBinding)>,
    pub missing: Vec<usize>,
    pub other_revisions: Vec<&'a PublishedBinding>,
    pub unpartitioned: usize,
}

fn scope_work(scope: &DeploymentScope) -> Result<usize, Error> {
    scope
        .name
        .iter()
        .map(String::len)
        .chain([scope.account_scope.len(), scope.resource_scope.len()])
        .try_fold(16usize, |n, len| {
            n.checked_add(len).ok_or(Error("RESOURCE_LIMIT"))
        })
}
fn row_work(row: &BTreeMap<String, Value>) -> Result<usize, Error> {
    row.iter().try_fold(16usize, |n, (key, value)| {
        let bytes = value
            .as_object()
            .ok_or(Error("INVALID_PARTITION_COORDINATE"))?
            .values()
            .try_fold(0usize, |n, value| {
                n.checked_add(value.as_str().map_or(1, str::len))
                    .ok_or(Error("RESOURCE_LIMIT"))
            })?;
        n.checked_add(key.len())
            .and_then(|n| n.checked_add(bytes + 8))
            .ok_or(Error("RESOURCE_LIMIT"))
    })
}
fn selected(
    binding: &PublishedBinding,
    asset: &str,
    scope: &DeploymentScope,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<bool, Error> {
    charge(binding.coordinate.asset_key_id.len() + asset.len() + 1)?;
    if binding.coordinate.asset_key_id != asset {
        return Ok(false);
    }
    charge(
        scope_work(scope)?
            .checked_add(scope_work(&binding.coordinate.scope)?)
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    Ok(binding.coordinate.scope == *scope)
}
fn growth<T>(values: &Vec<T>) -> Result<usize, Error> {
    let copied = if values.len() == values.capacity() {
        values
            .len()
            .checked_mul(std::mem::size_of::<T>())
            .ok_or(Error("RESOURCE_LIMIT"))?
    } else {
        0
    };
    copied
        .checked_add(std::mem::size_of::<T>() + 32)
        .ok_or(Error("RESOURCE_LIMIT"))
}
pub fn assess<'a>(
    space: &PinnedSpace,
    asset_key_id: &str,
    scope: &DeploymentScope,
    bindings: impl Iterator<Item = &'a PublishedBinding>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Coverage<'a>, Error> {
    let mut result = Coverage {
        covered: Vec::new(),
        missing: Vec::new(),
        other_revisions: Vec::new(),
        unpartitioned: 0,
    };
    charge(
        space
            .len()
            .checked_mul(std::mem::size_of::<Option<&PublishedBinding>>())
            .and_then(|n| n.checked_add(32))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let mut found = vec![None; space.len()];
    // Filter asset/scope/revision once per binding, not once per expected tuple.
    for binding in bindings {
        if !selected(binding, asset_key_id, scope, charge)? {
            continue;
        }
        let Some(partition) = &binding.coordinate.partition else {
            result.unpartitioned = result
                .unpartitioned
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            continue;
        };
        charge(partition.space_revision_id.len() + space.id().len())?;
        if partition.space_revision_id != space.id() {
            charge(growth(&result.other_revisions)?)?;
            result.other_revisions.push(binding);
            continue;
        }
        let mut matched = false;
        for (index, member) in space.space().members.iter().enumerate() {
            charge(
                row_work(member)?
                    .checked_add(row_work(&partition.values)?)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if partition.values == *member {
                if found[index].is_some() {
                    return Err(Error("DUPLICATE_COVERAGE_BINDING"));
                }
                found[index] = Some(binding);
                matched = true;
                break;
            }
        }
        if !matched {
            return Err(Error("PARTITION_NOT_IN_SPACE"));
        }
    }
    for (index, binding) in found.into_iter().enumerate() {
        charge(1)?;
        if let Some(binding) = binding {
            charge(growth(&result.covered)?)?;
            result.covered.push((index, binding));
        } else {
            charge(growth(&result.missing)?)?;
            result.missing.push(index);
        }
    }
    Ok(result)
}
