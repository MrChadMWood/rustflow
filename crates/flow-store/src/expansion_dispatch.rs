//! Native membership selection beneath the existing workflow frontier. This is
//! neither a second ready queue nor permission to execute under a prior owner.
use super::*;
use std::collections::BTreeMap;

pub enum ExpansionFamilyStep {
    Run {
        seal_intent: String,
        ordinal: u64,
        command_id: Option<String>,
    },
    Finish,
}

impl Store<'_> {
    pub fn expansion_scheduling_enabled(&self) -> Result<bool, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            expansion_families::enabled(&self.connection, self.profile)
        })();
        operation.finish(&self.connection, result)
    }

    /// Select within an already-ready original family, never across workflow
    /// frontiers. Ordinary admission/permission and the existing child allocator
    /// independently revalidate the selected identity before execution.
    pub fn workflow_expansion_step(
        &self,
        workflow: &str,
        path: &str,
    ) -> Result<Option<ExpansionFamilyStep>, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.workflow_expansion_step_inner(workflow, path);
        operation.finish(&self.connection, result)
    }

    fn workflow_expansion_step_inner(
        &self,
        workflow: &str,
        path: &str,
    ) -> Result<Option<ExpansionFamilyStep>, Error> {
        self.artifact_owner()?;
        self._guard.verify(&self.root)?;
        let c = &self.connection;
        let p = self.profile;
        if !expansion_families::enabled(c, p)? {
            return Ok(None);
        }
        let (initial, _cohort) =
            expansion_publication::load_workflow_context(c, p, &self.root, workflow)?;
        let profile_owner = read_operation::cohort_context(c)?
            .map(|context| context.profile_owner(c))
            .transpose()?;
        let p = profile_owner.as_deref().unwrap_or(p);
        invocation_segments::require_owner(c, p, &initial, &self.stamp)?;
        if workflows::outcome(c, p, workflow)?.is_some() {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let Some(publication) =
            expansion_publication::template_publication(c, p, &self.root, workflow, path)?
        else {
            if initial["declared_expansions"]["templates"]
                .get(path)
                .is_some()
            {
                return Err(Error("DECLARED_EXPANSION_SEAL_REQUIRED"));
            }
            return Ok(None);
        };
        mapped_invocation_authority::current(c, p, &initial, &self.stamp)?;
        let history = workflows::current_history(c, p, &initial)?;
        let loaded = if history.is_none() {
            Some(workflows::task_views(c, p, &initial)?)
        } else {
            None
        };
        let completed = if let Some(history) = &history {
            history.task_reads()?
        } else {
            loaded
                .as_ref()
                .ok_or(Error("CORRUPT_STORE"))?
                .iter()
                .map(|(path, receipt)| (path.as_str(), json::FieldRead::Value(&**receipt)))
                .collect()
        };
        workflows::require_task_ready(
            c,
            p,
            &initial,
            path,
            completed.iter().map(|(path, receipt)| (*path, *receipt)),
        )?;
        let mut members = BTreeMap::new();
        for id in expansion_children::member_commands_with_initial(c, p, &initial)? {
            let child = expansion_children::read_child(c, p, &id)?.ok_or(Error("CORRUPT_STORE"))?;
            if child["child"]["seal_id"] != publication.seal_id {
                if initial["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"]
                    == 2
                {
                    expansion_publication::validate_foreign_family_child(c, p, workflow, &child)?;
                    continue;
                }
                return Err(Error("CORRUPT_STORE"));
            }
            if child["child"]["template_path"] != path {
                continue;
            }
            let ordinal = flow_model::worker::unsigned(
                child["child"]["ordinal"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )?;
            let terminal = if let Some(history) = &history {
                history.completion_data(c, p, &id)?.is_some()
            } else {
                task_completions::read(c, p, &id)?.is_some()
            };
            if ordinal >= publication.count || members.insert(ordinal, (id, terminal)).is_some() {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        // Inspect all authenticated members before returning a candidate. A
        // corrupt later member must not turn into an executable prefix proof.
        for ordinal in 0..publication.count {
            match members.remove(&ordinal) {
                Some((_, true)) => (),
                pending => {
                    let command_id = pending.map(|(id, _)| id);
                    if let Some(id) = &command_id
                        && runtime_admissions::load(c, p, id)?.is_some()
                    {
                        return Err(Error("RESOURCE_BUSY"));
                    }
                    return Ok(Some(ExpansionFamilyStep::Run {
                        seal_intent: publication.intent,
                        ordinal,
                        command_id,
                    }));
                }
            }
        }
        Ok(Some(ExpansionFamilyStep::Finish))
    }
}
