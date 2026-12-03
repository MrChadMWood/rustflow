//! Dedicated owner for an ordinary exact versioned return. No runner selects it.

use super::*;
use flow_model::result_bundle::ResultBundle;
use flow_store::artifact_verification::S3VersionReader;

/// A distinct owned connection; do not use a renewal or worker slot for acceptance.
pub struct Acceptance(Control);

pub struct CompletionDeadlines {
    pub preflight: Instant,
    pub artifact: Instant,
    pub acceptance: Instant,
}

impl Acceptance {
    #[cfg(any(test, feature = "unix-control-test"))]
    pub fn attach(
        path: &Path,
        config: &Config,
        deployment: Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        Control::attach(path, config, deployment, until).map(Self)
    }

    #[cfg(feature = "remote-pg-startup")]
    pub fn attach_tls(
        endpoint: &ProvisionedTls<'_>,
        allowance: &mut StartupAllowance,
        deployment: Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        Control::attach_tls(endpoint, allowance, deployment, until).map(Self)
    }

    /// The caller retains both parts of the original envelope, including on
    /// unacknowledged return. The trusted reader must bound its own blocking I/O.
    pub fn complete_s3_bundle(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        reader: &impl S3VersionReader,
        byte_limit: u64,
        deadlines: CompletionDeadlines,
    ) -> Result<Receipt, Error> {
        let exact = bundle::S3Return::new(&self.0.deployment, completion, bundle)?;
        let fresh_limit = self.snapshot(deadlines.preflight, |tx, deployment| {
            if lookup_receipt(tx, &completion.commit, &deployment.namespace)?.is_some() {
                return Ok(None);
            }
            exact.byte_limit(tx, deployment, byte_limit).map(Some)
        })?;
        let Some(fresh_limit) = fresh_limit else {
            return self.command(deadlines.preflight, |tx, deployment| {
                exact.replay(tx, deployment)
            });
        };
        let verified = exact.verify(reader, fresh_limit, deadlines.artifact)?;
        let prepared = checkpoint::prepare_verified_s3_return(verified)?;
        self.command(deadlines.acceptance, |tx, deployment| {
            prepared.decide(tx, deployment)
        })
    }

    /// Metadata-only resolution on a separately attached owner. A miss is not
    /// proof of rollback and cannot write or verify a fresh acceptance.
    pub fn replay_s3_bundle(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        until: Instant,
    ) -> Result<Option<Receipt>, Error> {
        let exact = bundle::S3Return::new(&self.0.deployment, completion, bundle)?;
        if !self.snapshot(until, |tx, deployment| {
            Ok(lookup_receipt(tx, &completion.commit, &deployment.namespace)?.is_some())
        })? {
            return Ok(None);
        }
        self.command(until, |tx, deployment| exact.replay(tx, deployment))
            .map(Some)
    }

    fn snapshot<T>(
        &mut self,
        until: Instant,
        decide: impl FnOnce(&mut Exchange<'_>, &Deployment) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.exchange(
            until,
            "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
            READ_SETTINGS,
            |tx, deployment| {
                inspect_deployment(tx, deployment)?;
                decide(tx, deployment)
            },
        )
    }

    fn command<T>(
        &mut self,
        until: Instant,
        decide: impl FnOnce(&mut Exchange<'_>, &Deployment) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.exchange(
            until,
            "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
            WRITE_SETTINGS,
            |tx, deployment| {
                lock_active_deployment(tx, deployment)?;
                decide(tx, deployment)
            },
        )
    }

    fn exchange<T>(
        &mut self,
        until: Instant,
        start: &str,
        settings: &str,
        decide: impl FnOnce(&mut Exchange<'_>, &Deployment) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut session = self.0.session.take().ok_or(Error::ControlUnacknowledged)?;
        let result =
            session.transaction(until, start, settings, |tx| decide(tx, &self.0.deployment));
        if result.is_ok() {
            self.0.session = Some(session);
        }
        result
    }
}
