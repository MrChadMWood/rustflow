//! Declared expansion dispatch constraints, not active-membership proof, resource
//! reservation, effect isolation testimony or execution authority.
use crate::{
    Error, expansion_template, identity, profile::OperationalProfile, task_context::ResourceUsage,
    workflow,
};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConcurrencyRequirement {
    DeclaredPure,
    Exclusive,
}

struct TaskRequirements {
    concurrency: ConcurrencyRequirement,
    resources: ResourceUsage,
}

/// Includes ordinary authored tasks as well as templates. A future native
/// dispatcher must supply every unresolved active instance from durable facts,
/// including ordinary work; absence from a caller's iterator is not quiescence.
pub struct ExpansionSafety {
    profile_id: String,
    tasks: BTreeMap<String, TaskRequirements>,
}

impl ExpansionSafety {
    pub fn new(
        definition: &Value,
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        charge(1)?;
        let bytes = identity::canonical(definition, p.limits)?.len();
        charge(bytes)?;
        workflow::validate_definition(definition, p)?;
        expansion_template::require_definition_identity(definition, p, charge)?;
        let mut tasks = BTreeMap::new();
        for task in definition["payload"]["tasks"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
            charge(
                path.len()
                    .checked_add(identity::canonical(&task["resources"], p.limits)?.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            // Scope/adapter/dedup IDs do not establish disjointness or make an
            // observation harmless. Only the explicit PURE declaration permits
            // overlap; this is a declared trust contract, not a sandbox proof.
            let concurrency = if task["effect_contract"]["kind"] == "PURE" {
                ConcurrencyRequirement::DeclaredPure
            } else {
                ConcurrencyRequirement::Exclusive
            };
            let resources = ResourceUsage::from_task(&task["resources"], p)?;
            tasks.insert(
                path.to_owned(),
                TaskRequirements {
                    concurrency,
                    resources,
                },
            );
        }
        Ok(Self {
            profile_id: p.profile_id.clone(),
            tasks,
        })
    }

    pub fn requirement(&self, template_path: &str) -> Result<ConcurrencyRequirement, Error> {
        Ok(self
            .tasks
            .get(template_path)
            .ok_or(Error("EXPANSION_TASK_NOT_FOUND"))?
            .concurrency)
    }

    /// Pure proposed-active-set check. Repeated paths represent separate active
    /// instances and each consumes resources; no deduplication is performed.
    /// Uncertain/unreleased instances must remain active until native lifecycle
    /// proof releases them. This result is never a Store admission permit.
    pub fn check_dispatch<'a>(
        &self,
        requested_path: &str,
        active_template_paths: impl IntoIterator<Item = &'a str>,
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        charge(
            requested_path
                .len()
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if self.profile_id != p.profile_id {
            return Err(Error("EXPANSION_PROFILE_MISMATCH"));
        }
        let requested = self
            .tasks
            .get(requested_path)
            .ok_or(Error("EXPANSION_TASK_NOT_FOUND"))?;
        let mut total = requested.resources.clone();
        if !total.within(p)? {
            return Err(Error("RESOURCE_BUSY"));
        }
        for path in active_template_paths {
            charge(path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            let active = self
                .tasks
                .get(path)
                .ok_or(Error("EXPANSION_TASK_NOT_FOUND"))?;
            if requested.concurrency == ConcurrencyRequirement::Exclusive
                || active.concurrency == ConcurrencyRequirement::Exclusive
            {
                return Err(Error("EXPANSION_EFFECT_CONFLICT"));
            }
            total = total
                .checked_add(&active.resources)
                .map_err(|_| Error("RESOURCE_BUSY"))?;
            if !total.within(p)? {
                return Err(Error("RESOURCE_BUSY"));
            }
        }
        Ok(())
    }
}
