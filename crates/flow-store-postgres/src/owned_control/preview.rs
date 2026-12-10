//! Owned SQL for the installed, unconfigured scalar preview.

use super::*;
use flow_model::preview_submission::{PreviewSubmission, validate_preview_plan};
use flow_store::native_task::local_preview::{MAX_TASKS, RUN, TaskSnapshot, output_contract};

impl Control {
    /// Bind a launcher owner before any worker can claim. Fresh schema and
    /// plan commit together; resume verifies the supplied exact graph and the
    /// active incarnation in one read-only snapshot.
    pub fn open_scalar_preview(
        path: &Path,
        config: &Config,
        tasks: &[PreviewSubmission<'_>],
        fresh: bool,
        until: Instant,
    ) -> Result<Self, Error> {
        validate_preview_plan(tasks)?;
        validate(
            ordinary_retry::preview_invocation(tasks[0].invocation)
                && tasks[0].invocation.output_contract == output_contract(),
        )?;
        let mut session = Session::connect_peer(PeerStartup::legacy_fixture(path, config), until)?;
        let deployment = if fresh {
            session.transaction(
                until,
                "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
                WRITE_SETTINGS,
                |tx| {
                    let deployment = local_preview::initialize_preview(tx, None)?;
                    local_preview::prepare_fresh_plan(tx, &deployment)?;
                    local_preview::insert_plan(tx, tasks, &Default::default())?;
                    Ok(deployment)
                },
            )?
        } else {
            session.transaction(
                until,
                "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
                READ_SETTINGS,
                |tx| {
                    local_preview::require_preview_server(tx)?;
                    let deployment = local_preview::preview_deployment(tx)?;
                    verify_attach_format(tx)?;
                    local_preview::verify_plan_in(tx, &deployment, tasks)?;
                    Ok(deployment)
                },
            )?
        };
        Ok(Self {
            deployment,
            session: Some(session),
        })
    }

    pub fn deployment(&self) -> &Deployment {
        &self.deployment
    }

    pub fn register_preview_worker(
        &mut self,
        worker: &str,
        until: Instant,
    ) -> Result<String, Error> {
        validate(valid_key(worker))?;
        self.command(until, |tx, deployment| {
            register_worker_in(tx, deployment, worker)
        })
    }

    pub fn preview_ready(&mut self, until: Instant) -> Result<Vec<InvocationId>, Error> {
        self.snapshot(until, |tx, _| {
            require_active_snapshot(tx)?;
            ready_page(tx, include_str!("../ready.sql"), None, MAX_TASKS).map(|page| page.ready)
        })
    }

    pub fn preview_expired(&mut self, until: Instant) -> Result<Vec<InvocationId>, Error> {
        self.snapshot(until, |tx, _| {
            require_active_snapshot(tx)?;
            expired_in(tx, MAX_TASKS)
        })
    }

    pub fn recover_preview_expired(
        &mut self,
        id: &InvocationId,
        until: Instant,
    ) -> Result<Recovery, Error> {
        validate(id.run == RUN && id.is_valid())?;
        self.command(until, |tx, _| recover_expired_in(tx, id))
    }

    pub fn preview_has_work(&mut self, until: Instant) -> Result<bool, Error> {
        self.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            local_preview::has_work_in(tx, deployment)
        })
    }

    pub fn preview_snapshot(&mut self, until: Instant) -> Result<Vec<TaskSnapshot>, Error> {
        self.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            local_preview::snapshot_in(tx, deployment)
        })
    }
}
