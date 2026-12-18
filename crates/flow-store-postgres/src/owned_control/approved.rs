//! Owned SQL for the installed worker of operator-approved ordinary runs.

use super::*;
use crate::plan_approval::{self, ApprovalRecord, ApprovedTask};
use flow_model::{
    preview_submission::{PreviewSubmission, is_approved_run},
    result_bundle::ResultBundle,
};

impl Control {
    /// Attach a launcher to an active local deployment that holds only
    /// approved-route runs. No plan is installed or verified here; each
    /// claim checks its current approval and exact pins.
    pub fn open_approved(path: &Path, config: &Config, until: Instant) -> Result<Self, Error> {
        let mut session = Session::connect_peer(PeerStartup::legacy_fixture(path, config), until)?;
        let deployment = session.transaction(
            until,
            "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
            READ_SETTINGS,
            |tx| {
                local_preview::require_preview_server(tx)?;
                let deployment = local_preview::preview_deployment(tx)?;
                verify_attach_format(tx)?;
                if placement::read_head(tx)?.is_some() || local_preview::has_link(tx)? {
                    return Err(Rejection::Conflict.into());
                }
                Ok(deployment)
            },
        )?;
        Ok(Self {
            deployment,
            session: Some(session),
            retain_on_stale: false,
            report: None,
        })
    }

    pub fn approved_records(&mut self, until: Instant) -> Result<Vec<ApprovalRecord>, Error> {
        self.snapshot(until, |tx, deployment| {
            plan_approval::records_in(tx, &deployment.namespace)
        })
    }

    /// Admit one task of an approved run under its current approval.
    /// A missing or revoked approval is `Error::NotApproved`; crossed or
    /// changed pins refuse with `Conflict`. Neither creates an attempt.
    pub fn claim_approved(
        &mut self,
        expected: PreviewSubmission<'_>,
        pins: &str,
        worker: &str,
        lease_ms: u32,
        until: Instant,
    ) -> Result<Option<Admission>, Error> {
        let id = &expected.invocation.id;
        validate(is_approved_run(&id.run))?;
        let Some(request) = protected::ClaimRequest::new(
            id,
            worker,
            lease_ms,
            protected::ClaimRoute::Approved(pins),
        )?
        else {
            return Ok(None);
        };
        // A missing or revoked approval is decided before any write and is a
        // definitive refusal of that run only: the exchange commits and this
        // worker authority stays usable for the other supplied runs.
        self.command(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            match request.decide_with_submission(tx, deployment, Some(expected)) {
                Err(Error::NotApproved) => Ok(Err(Error::NotApproved)),
                decided => decided.map(Ok),
            }
        })?
    }

    pub fn recover_approved_expired(
        &mut self,
        id: &InvocationId,
        until: Instant,
    ) -> Result<Recovery, Error> {
        validate(is_approved_run(&id.run) && id.is_valid())?;
        self.command(until, |tx, deployment| {
            recover_expired_in(tx, deployment, id)
        })
    }

    pub fn approved_has_work(
        &mut self,
        supervised: &[(&str, &str)],
        admissible: &[(&str, &str)],
        until: Instant,
    ) -> Result<bool, Error> {
        self.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            plan_approval::has_work_in(tx, supervised, admissible)
        })
    }

    pub fn approved_snapshot(
        &mut self,
        runs: &[(&str, &str)],
        until: Instant,
    ) -> Result<(Vec<ApprovalRecord>, Vec<ApprovedTask>), Error> {
        self.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            Ok((
                plan_approval::records_in(tx, &deployment.namespace)?,
                plan_approval::snapshot_in(tx, &deployment.namespace, runs)?,
            ))
        })
    }

    /// Read a claim-pinned predecessor of an approved run. The caller
    /// compares the receipt and bundle with its admission evidence.
    pub fn lookup_approved_predecessor(
        &mut self,
        commit: &str,
        with_bundle: bool,
        until: Instant,
    ) -> Result<Option<(Receipt, Option<ResultBundle>)>, Error> {
        validate(valid_key(commit))?;
        self.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            checkpoint::lookup_approved_predecessor(tx, deployment, commit, with_bundle)
        })
    }
}

impl Acceptance {
    /// Retain the exact envelope, then accept it, as for the stock scalar
    /// route. A retained envelope makes later loss recovery hold, not retry.
    pub fn complete_approved_inline(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        deadline: impl Fn() -> Instant,
    ) -> Result<Receipt, Error> {
        let prepared = checkpoint::prepare_approved_inline(&self.0.deployment, completion, bundle)?;
        self.0.command(deadline(), |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            prepared.retain_preview(tx, deployment)
        })?;
        self.0.command(deadline(), |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            prepared.decide(tx, deployment)
        })
    }

    /// Resolve a missing ACK with the exact original envelope.
    pub fn lookup_approved_inline(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        until: Instant,
    ) -> Result<Option<Receipt>, Error> {
        checkpoint::validate_approved_inline(&self.0.deployment, completion, bundle)?;
        self.0.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            checkpoint::lookup_preview_result(tx, deployment, completion, bundle)
        })
    }
}
