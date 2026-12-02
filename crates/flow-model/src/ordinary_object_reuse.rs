//! Pure, per-input compatibility for retained ordinary managed object returns.
//!
//! Neither a native history lookup nor an attestation verifier. A trusted
//! caller must read and authenticate the accepted input (including its receipt,
//! producer and deployment) and obtain evidence for the same candidate launch.
//! Never populate candidate evidence directly from an SDK request, a worker's
//! self-report, or the original submitter's environment diagnostics.

use crate::{
    artifact_ref::ArtifactRef,
    native_task::valid_digest,
    ordinary_object::{CodecId, ObjectCodec, ObjectPlan},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};

/// Projection of *retained* native pins, not the current authoring defaults.
pub struct RetainedObject<'a> {
    pub producer: &'a str,
    /// Ordinary source graph revision; for a linked revision, its verified
    /// parent graph revision, not the target's derived revision.
    pub source_revision: &'a str,
    pub output_contract: &'a str,
    pub objects: Option<&'a ObjectPlan>,
    /// The accepted receipt's outcome digest, not its commit or blob digest.
    pub outcome: &'a str,
    pub artifact: &'a ArtifactRef,
}

/// Trusted facts about one candidate launch under its actual execution and
/// read authority. These values describe evidence; constructing them does
/// not establish its provenance or grant access.
#[derive(Default)]
pub struct CandidateEvidence<'a> {
    /// Exact graph identity derived from the source/plan bound to this launch.
    /// Not a host path, interpreter fingerprint or package closure identity.
    pub source_revision: Option<&'a str>,
    /// Exact contract the trusted candidate decoder can honor for this input.
    /// Echoing the retained descriptor is not evidence of decoder support.
    pub codec: Option<&'a ObjectCodec>,
    pub access: ArtifactAccess<'a>,
}

#[derive(Default)]
pub enum ArtifactAccess<'a> {
    #[default]
    Unavailable,
    /// A known access incompatibility in the candidate's configured scope.
    Denied(&'a ArtifactRef),
    /// The candidate's authorized read path verified the exact retained bytes
    /// (including reference version, length and digest where applicable).
    Verified(&'a ArtifactRef),
}

#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub enum Compatibility<'a> {
    /// Exact pinned JSON contract, source graph and artifact access match.
    /// This is compatibility evidence, not permission to dispatch.
    VerifiedExact(&'a ObjectCodec),
    Incompatible(Incompatibility),
    Unavailable(MissingEvidence),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Incompatibility {
    RetainedIdentity,
    RetainedContract,
    ArtifactNotInOutcome,
    ArtifactTooLarge,
    SourceRevision,
    DecoderContract,
    ArtifactAccess,
}

#[derive(Debug, PartialEq, Eq)]
pub enum MissingEvidence {
    RetainedPlan,
    SourceRevision,
    DecoderSupport,
    ExecutableDecoderIdentity,
    ArtifactAccess,
}

/// Compare one exact retained input, without loading payloads, importing code,
/// selecting an alternate codec/producer, or scheduling recomputation. After
/// validating the retained pins, prefer known mismatches to missing candidate
/// evidence. Evidence for a different object says nothing about this object.
pub fn assess<'a>(
    retained: RetainedObject<'a>,
    candidate: CandidateEvidence<'_>,
) -> Compatibility<'a> {
    use Compatibility::{Incompatible, Unavailable};

    if ![
        retained.source_revision,
        retained.output_contract,
        retained.outcome,
    ]
    .into_iter()
    .all(valid_digest)
    {
        return Incompatible(Incompatibility::RetainedIdentity);
    }
    let Some(objects) = retained.objects else {
        return Unavailable(MissingEvidence::RetainedPlan);
    };
    if !objects.is_valid() || objects.digest() != retained.output_contract {
        return Incompatible(Incompatibility::RetainedContract);
    }
    let Some(codec) = objects.outputs.get(retained.producer) else {
        // A scalar producer is not an alternate source for this object input.
        return Incompatible(Incompatibility::RetainedContract);
    };
    if retained.artifact.byte_count() > codec.max_bytes {
        return Incompatible(Incompatibility::ArtifactTooLarge);
    }
    // The accepted ordinary return has no named outputs or checks. Compare
    // the same canonical envelope used by native acceptance and linked pins.
    let bundle = ResultBundle::new(
        retained.artifact.workspace_id(),
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(retained.artifact.clone())),
            outputs: vec![],
            checks: vec![],
        },
    );
    if !bundle.is_ok_and(|bundle| bundle.outcome_digest() == retained.outcome) {
        return Incompatible(Incompatibility::ArtifactNotInOutcome);
    }

    if candidate
        .source_revision
        .is_some_and(|revision| revision != retained.source_revision)
    {
        return Incompatible(Incompatibility::SourceRevision);
    }
    if candidate.codec.is_some_and(|observed| observed != codec) {
        return Incompatible(Incompatibility::DecoderContract);
    }
    if matches!(candidate.access, ArtifactAccess::Denied(reference) if reference == retained.artifact)
    {
        return Incompatible(Incompatibility::ArtifactAccess);
    }
    if candidate.source_revision.is_none() {
        return Unavailable(MissingEvidence::SourceRevision);
    }
    // The currently retained pins cannot identify the executable decoder or
    // the import/package environment of pickle or a custom module.
    if codec.id != CodecId::Json {
        return Unavailable(MissingEvidence::ExecutableDecoderIdentity);
    }
    if candidate.codec.is_none() {
        return Unavailable(MissingEvidence::DecoderSupport);
    }
    if !matches!(candidate.access, ArtifactAccess::Verified(reference) if reference == retained.artifact)
    {
        return Unavailable(MissingEvidence::ArtifactAccess);
    }
    Compatibility::VerifiedExact(codec)
}
