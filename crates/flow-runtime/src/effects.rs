//! Explicit enrollment through the ordinary native workflow dispatcher.
use super::*;

impl PythonWorkflow<'_, '_> {
    /// Approve one operation before dispatch using the same selected command and
    /// immutable inputs as execution. This neither runs a task nor grants retry.
    pub fn approve_external_effect(
        &mut self,
        path: &str,
        request: &flow_model::effects::EffectRequest,
    ) -> Result<Value, Error> {
        if self.replay.is_some() || self.reused_group || self.in_flight.contains_key(path) {
            return Err(Error("EFFECT_APPROVAL_TOO_LATE"));
        }
        let id = self.command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        let progress = self.store.workflow_progress_view(id)?;
        let task = progress.initial()["construction"]["definition"]["payload"]["tasks"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .find(|task| task["path"] == path)
            .ok_or(Error("WORKFLOW_TASK_NOT_SELECTED"))?;
        let (command, _) = self.selected_task_command(&progress, path, task)?;
        let environment = python_builder::environment_record(&self.interpreter, self.profile)?;
        let payload = &environment["payload"];
        self.store.approve_external_effect(
            &command,
            Selection {
                interpreter_identity: payload["interpreter_identity"]
                    .as_str()
                    .ok_or(Error("INVALID_RECORD"))?,
                interpreter_digest: payload["interpreter_digest"]
                    .as_str()
                    .ok_or(Error("INVALID_RECORD"))?,
                abi: payload["abi"].as_str().ok_or(Error("INVALID_RECORD"))?,
                profile_id: &self.profile.profile_id,
            },
            request,
        )
    }
}
