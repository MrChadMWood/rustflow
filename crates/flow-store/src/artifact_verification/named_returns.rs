//! Verify a complete named-return proposal before entering the native transaction.

use super::{S3VersionReader, check_deadline, verify_configured_s3_version};
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    result_bundle::{NamedReturnBundle, NamedReturnContract},
    workflow::partitions::ports::TaskPort,
};
use std::time::Instant;

#[cfg(target_os = "linux")]
use crate::native_artifacts::LocalArtifacts;

type S3Verifier<'a> = dyn Fn(&ArtifactRef, u64, Instant) -> Result<(), Error> + 'a;

/// Only deployment-configured handles. An unconfigured backend is refused;
/// a proposal cannot select a root, endpoint, credentials, or fallback reader.
#[derive(Default)]
pub struct NamedReturnStorage<'a> {
    #[cfg(target_os = "linux")]
    local: Option<&'a LocalArtifacts>,
    s3: Option<Box<S3Verifier<'a>>>,
}

impl<'a> NamedReturnStorage<'a> {
    #[cfg(target_os = "linux")]
    pub fn with_local(mut self, artifacts: &'a LocalArtifacts) -> Self {
        self.local = Some(artifacts);
        self
    }

    pub fn with_s3(mut self, reader: &'a impl S3VersionReader) -> Self {
        self.s3 = Some(Box::new(move |reference, limit, deadline| {
            verify_configured_s3_version(reader, reference, limit, deadline)
        }));
        self
    }

    fn verifier(&self, reference: &ArtifactRef) -> Result<&S3Verifier<'_>, Error> {
        self.s3
            .as_deref()
            .filter(|_| reference.s3_object().is_some())
            .ok_or(Error("ARTIFACT_BACKEND_MISMATCH"))
    }

    fn check_backend(&self, reference: &ArtifactRef) -> Result<(), Error> {
        #[cfg(target_os = "linux")]
        if self.local.is_some() && reference.s3_object().is_none() {
            return Ok(());
        }
        self.verifier(reference).map(|_| ())
    }

    fn verify_exact(&self, reference: &ArtifactRef, deadline: Instant) -> Result<(), Error> {
        let size = reference.byte_count();
        #[cfg(target_os = "linux")]
        if let Some(local) = self.local
            && reference.s3_object().is_none()
        {
            return local.verify_durable(reference, size, deadline);
        }
        self.verifier(reference)?(reference, size, deadline)
    }

    /// Verify every required slot within a shared payload budget and absolute
    /// deadline. Each distinct full reference is charged and read once; each
    /// stream may also read one EOF probe byte. No bytes are decoded or returned.
    pub fn verify<'p>(
        &self,
        workspace: &str,
        contract: &'p NamedReturnContract,
        bundle: &'p NamedReturnBundle,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<VerifiedNamedReturns<'p>, Error> {
        check_deadline(deadline)?;
        if workspace != bundle.workspace() {
            return Err(Error("ARTIFACT_WORKSPACE_MISMATCH"));
        }
        contract.validate_bundle(bundle)?;
        let mut remaining = byte_limit;
        let mut distinct = Vec::new();
        let mut slots = Vec::new();
        // Model validation bounds this list to 64 and checks each codec limit.
        // Do all payload accounting before the first read. Equal digests alone
        // do not establish identity across backends, lengths or S3 versions.
        for (name, reference) in bundle.proposal().slots() {
            let port = TaskPort::named_output(contract.task(), name, PORT_LIMITS)?;
            slots.push((port, reference));
            if !distinct.contains(&reference) {
                self.check_backend(reference)?;
                remaining = remaining
                    .checked_sub(reference.byte_count())
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                distinct.push(reference);
            }
        }
        for reference in distinct {
            check_deadline(deadline)?;
            self.verify_exact(reference, deadline)?;
        }
        let verified: Vec<_> = slots
            .iter()
            .map(|(port, reference)| (port, *reference))
            .collect();
        contract.match_verified(bundle, &verified)?;
        check_deadline(deadline)?;
        Ok(VerifiedNamedReturns {
            contract,
            bundle,
            deadline,
        })
    }
}

const PORT_LIMITS: flow_model::Limits = flow_model::Limits {
    bytes: 64,
    depth: 1,
    nodes: 1,
    integer_digits: 1,
};

/// Complete exact-byte verification of this immutable proposal only. Not a
/// receipt, retention pin, native fence, or authority to accept. The caller
/// must keep the configured namespace protected through fenced acceptance.
pub struct VerifiedNamedReturns<'a> {
    contract: &'a NamedReturnContract,
    bundle: &'a NamedReturnBundle,
    deadline: Instant,
}

impl<'a> VerifiedNamedReturns<'a> {
    pub fn contract(&self) -> &'a NamedReturnContract {
        self.contract
    }

    pub fn bundle(&self) -> &'a NamedReturnBundle {
        self.bundle
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }
}
