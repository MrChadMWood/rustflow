//! One owner-selected executable and placement binding, independent of workers.
use super::{DefinitionRevision, Error, Graph, Result, TaskPlacement};
use crate::runner::wire::Plan;
use flow_model::native_task::{Invocation, valid_digest};
use serde::Deserialize;

// This complete plan is the planner owner's approval input, not a template
// filled by a project. The task uses the baseline RustFlow decorator, with
// no extra application imports, input bindings or execution overrides.
const REVIEWED_PLAN: &str = r#"{
    "version": 1,
    "source": "from flow_sdk.local import task\n\n@task\ndef load():\n    return 1\n",
    "tasks": [{"name": "load", "inputs": {}}],
    "placement": {"requires": {"load": ["executor:python"]}, "profiles": {}}
}"#;
// Changing the executable definition must not silently retarget this approval.
const REVIEWED_DEFINITION: &str =
    "sha256:9fcef1b98e606466d4dba109b0ea893b0d19984b9f51006f33caebfb7fa5a900";
const RUNTIME_MANIFEST: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../contracts/python-relocated-runtime.json"
));

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub(in crate::runner) enum RuntimeClass {
    #[serde(rename = "INTERNAL_CPYTHON_313_LINUX_X86_64_GNU_RELOCATION_V1")]
    RelocatedCpython313LinuxX86_64GnuV1,
}

#[derive(Deserialize)]
struct Manifest {
    scope: RuntimeClass,
    interpreter_digest: String,
    tree_digest: String,
}

pub(in crate::runner) struct ReviewedScalar {
    invocation: Invocation,
    placement: TaskPlacement,
    runtime: Manifest,
}

impl ReviewedScalar {
    /// No project plan, worker choice, path or observation can select the
    /// requirement. Use the same executable and placement lowering as preview,
    /// but stop before policy compilation/cohort selection.
    pub(in crate::runner) fn plan() -> Result<Self> {
        let plan = Plan::read(REVIEWED_PLAN.as_bytes())?;
        let graph = Graph::new(&plan)?;
        let [entry] = graph.entries.as_slice() else {
            return Err(Error::Contract);
        };
        let definition = DefinitionRevision {
            task: entry.task.name.clone(),
            revision: entry.invocation.definition.clone(),
        };
        let (placement, _) = plan
            .placement
            .as_ref()
            .ok_or(Error::PlacementConfig)?
            .task_placement(&definition, None)?;
        let runtime: Manifest =
            serde_json::from_str(RUNTIME_MANIFEST).map_err(|_| Error::Contract)?;
        if entry.invocation.definition != REVIEWED_DEFINITION
            || !entry.invocation.is_valid()
            || !valid_digest(&runtime.interpreter_digest)
            || !valid_digest(&runtime.tree_digest)
        {
            return Err(Error::Contract);
        }
        Ok(Self {
            invocation: entry.invocation.clone(),
            placement,
            runtime,
        })
    }

    /// Hand the native owner the exact row inputs, not an attachable pin.
    pub(in crate::runner) fn handoff(&self) -> Submission<'_> {
        Submission { reviewed: self }
    }

    /// A caller with an already planned submission must join on the full tuple.
    /// A missing or different binding is not an unpinned fallback.
    pub(in crate::runner) fn handoff_for(
        &self,
        invocation: &Invocation,
        placement: Option<&TaskPlacement>,
    ) -> Result<Submission<'_>> {
        if invocation != &self.invocation || placement != Some(&self.placement) {
            return Err(Error::PlacementConflict);
        }
        Ok(self.handoff())
    }
}

/// Borrowed owner-approved inputs for one native submission transaction.
/// No deserialization or constructor from invocation/placement/digest strings.
pub(in crate::runner) struct Submission<'a> {
    reviewed: &'a ReviewedScalar,
}

impl<'a> Submission<'a> {
    pub(in crate::runner) fn invocation(&self) -> &'a Invocation {
        &self.reviewed.invocation
    }

    pub(in crate::runner) fn placement(&self) -> &'a TaskPlacement {
        &self.reviewed.placement
    }

    pub(in crate::runner) fn runtime(&self) -> (RuntimeClass, &'a str, &'a str) {
        let runtime = &self.reviewed.runtime;
        (
            runtime.scope,
            &runtime.interpreter_digest,
            &runtime.tree_digest,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::{
        identity::blob_digest,
        native_task::{LossPolicy, Rejection, TaskCommands},
    };
    use flow_store::native_task::{CommandError, SqliteTaskStore};

    #[test]
    fn approved_projection_and_native_transaction_inputs() {
        // Independently lower the exact candidate at the existing planner
        // boundary. It has a binding even without any candidate profiles.
        let candidate = Plan::read(REVIEWED_PLAN.as_bytes()).unwrap();
        let graph = Graph::new(&candidate).unwrap();
        let entry = &graph.entries[0];
        let config = candidate.placement.as_ref().unwrap();
        assert!(config.profiles.is_empty());
        let (binding, _) = config
            .task_placement(
                &DefinitionRevision {
                    task: entry.task.name.clone(),
                    revision: entry.invocation.definition.clone(),
                },
                None,
            )
            .unwrap();
        let approved = ReviewedScalar::plan().unwrap();
        let submission = approved
            .handoff_for(&entry.invocation, Some(&binding))
            .unwrap();
        let invocation = submission.invocation();
        let placement = submission.placement();
        assert_eq!(
            (
                &*invocation.id.run,
                &*invocation.id.revision,
                &*invocation.id.task
            ),
            ("local-preview-v1", REVIEWED_DEFINITION, "load")
        );
        assert_eq!(invocation.definition, REVIEWED_DEFINITION);
        assert_eq!(placement.task, "load");
        assert_eq!(
            placement.capabilities,
            ["executor:python".to_owned()].into()
        );
        assert_eq!(
            submission.runtime(),
            (
                RuntimeClass::RelocatedCpython313LinuxX86_64GnuV1,
                "sha256:8a9082ea4d03f7bed8b8802934fb4f7c13ebcc182cf8e939946f52058968175f",
                "sha256:6ebc62f0d78b5b5356b1a4c05e0d99789d080c262933a2bc8ea5161a984e8644",
            )
        );
        // Exercise the current transaction only with the existing fields.
        // No pin is written and the fixture never registers or claims.
        let root =
            std::env::temp_dir().join(format!("rustflow-reviewed-scalar-{}", std::process::id()));
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let root = Cleanup(root);
        let db = root.0.join("tasks.sqlite");
        let mut store = SqliteTaskStore::initialize(&db, "reviewed-scalar").unwrap();
        store.submit_placed(invocation, placement).unwrap();
        store.submit_placed(invocation, placement).unwrap();

        let mut wrong = placement.clone();
        wrong.capabilities.clear();
        assert!(matches!(
            store.submit_placed(invocation, &wrong),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        drop(store);
        let reader = SqliteTaskStore::open_read_only(&db).unwrap();
        assert_eq!(
            reader.ready(None, 2).unwrap().ready,
            std::slice::from_ref(&invocation.id)
        );
    }

    #[test]
    fn substitutions_refuse_before_any_native_handoff() {
        let approved = ReviewedScalar::plan().unwrap();
        let expected = approved.handoff();
        let invocation = expected.invocation();
        let placement = expected.placement();
        let substituted_source = REVIEWED_PLAN.replace("return 1", "return 2");
        let plan = Plan::read(substituted_source.as_bytes()).unwrap();
        let graph = Graph::new(&plan).unwrap();
        let replacement = blob_digest(b"replacement");
        for changed in [
            graph.entries[0].invocation.clone(),
            Invocation {
                definition: replacement.clone(),
                ..invocation.clone()
            },
            Invocation {
                inputs: replacement.clone(),
                ..invocation.clone()
            },
            Invocation {
                output_contract: replacement,
                ..invocation.clone()
            },
            Invocation {
                loss_policy: LossPolicy::RetrySafe,
                ..invocation.clone()
            },
        ] {
            assert_ne!(&changed, invocation);
            assert!(approved.handoff_for(&changed, Some(placement)).is_err());
        }
        for change in [
            |i: &mut Invocation| i.id.run = "other-run".into(),
            |i: &mut Invocation| i.id.revision = "other-revision".into(),
            |i: &mut Invocation| i.id.task = "other-instance".into(),
        ] {
            let mut changed = invocation.clone();
            change(&mut changed);
            assert!(approved.handoff_for(&changed, Some(placement)).is_err());
        }
        let mut changed = placement.clone();
        changed.task = "other-task".into();
        assert!(approved.handoff_for(invocation, Some(&changed)).is_err());
        changed = placement.clone();
        changed.capabilities.clear();
        assert!(approved.handoff_for(invocation, Some(&changed)).is_err());
        assert!(approved.handoff_for(invocation, None).is_err());

        for injection in [
            REVIEWED_PLAN.replacen(
                "\"version\": 1",
                "\"version\": 1, \"runtime_requirement\": {}",
                1,
            ),
            REVIEWED_PLAN.replacen(
                "\"profiles\": {}",
                "\"profiles\": {}, \"runtime_requirement\": {}",
                1,
            ),
        ] {
            assert!(Plan::read(injection.as_bytes()).is_err());
        }
    }
}
