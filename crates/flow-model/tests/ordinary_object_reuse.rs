use std::collections::BTreeMap;

use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    ordinary_object::{CodecId, ObjectCodec, ObjectPlan},
    ordinary_object_reuse::{
        ArtifactAccess, CandidateEvidence, Compatibility, Incompatibility, MissingEvidence,
        RetainedObject, assess,
    },
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};

const WORKSPACE: &str = "workspace:r128:0123456789abcdef0123456789abcdef";

struct Pins {
    objects: ObjectPlan,
    revision: String,
    contract: String,
    artifact: ArtifactRef,
    outcome: String,
}

impl Pins {
    fn new(id: CodecId, artifact: ArtifactRef) -> Self {
        let objects = ObjectPlan {
            outputs: BTreeMap::from([(
                "producer".into(),
                ObjectCodec {
                    id,
                    version: if id == CodecId::Custom { 2 } else { 1 },
                    max_bytes: 128,
                    module: (id == CodecId::Custom).then(|| "project.codec".into()),
                },
            )]),
        };
        let outcome = ResultBundle::new(
            WORKSPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Artifact(artifact.clone())),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap()
        .outcome_digest();
        Self {
            revision: blob_digest(b"exact source plan"),
            contract: objects.digest(),
            objects,
            artifact,
            outcome,
        }
    }

    fn retained(&self) -> RetainedObject<'_> {
        RetainedObject {
            producer: "producer",
            source_revision: &self.revision,
            output_contract: &self.contract,
            objects: Some(&self.objects),
            artifact: &self.artifact,
            outcome: &self.outcome,
        }
    }

    fn candidate(&self) -> CandidateEvidence<'_> {
        CandidateEvidence {
            source_revision: Some(&self.revision),
            codec: Some(&self.objects.outputs["producer"]),
            access: ArtifactAccess::Verified(&self.artifact),
        }
    }
}

fn local() -> ArtifactRef {
    ArtifactRef::local(WORKSPACE, &blob_digest(b"{}"), 2).unwrap()
}

#[test]
fn exact_json_returns_the_retained_codec_not_a_candidate_default() {
    let pins = Pins::new(CodecId::Json, local());
    let supported = pins.objects.outputs["producer"].clone();
    let result = assess(
        pins.retained(),
        CandidateEvidence {
            codec: Some(&supported),
            ..pins.candidate()
        },
    );
    let Compatibility::VerifiedExact(codec) = result else {
        panic!("unexpected compatibility: {result:?}");
    };
    assert!(std::ptr::eq(codec, &pins.objects.outputs["producer"]));
}

#[test]
fn missing_evidence_is_not_a_known_mismatch() {
    let pins = Pins::new(CodecId::Json, local());
    for (candidate, missing) in [
        (
            CandidateEvidence {
                source_revision: None,
                ..pins.candidate()
            },
            MissingEvidence::SourceRevision,
        ),
        (
            CandidateEvidence {
                codec: None,
                ..pins.candidate()
            },
            MissingEvidence::DecoderSupport,
        ),
        (
            CandidateEvidence {
                access: ArtifactAccess::Unavailable,
                ..pins.candidate()
            },
            MissingEvidence::ArtifactAccess,
        ),
    ] {
        assert_eq!(
            assess(pins.retained(), candidate),
            Compatibility::Unavailable(missing)
        );
    }
    let mut retained = pins.retained();
    retained.objects = None;
    assert_eq!(
        assess(retained, pins.candidate()),
        Compatibility::Unavailable(MissingEvidence::RetainedPlan)
    );
}

#[test]
fn known_graph_codec_or_access_mismatch_blocks_even_if_other_evidence_is_missing() {
    let pins = Pins::new(CodecId::Json, local());
    let other_graph = blob_digest(b"different source plan");
    let mut different_limit = pins.objects.outputs["producer"].clone();
    different_limit.max_bytes *= 2;
    for (candidate, mismatch) in [
        (
            CandidateEvidence {
                source_revision: Some(&other_graph),
                ..CandidateEvidence::default()
            },
            Incompatibility::SourceRevision,
        ),
        (
            CandidateEvidence {
                codec: Some(&different_limit),
                ..CandidateEvidence::default()
            },
            Incompatibility::DecoderContract,
        ),
        (
            CandidateEvidence {
                access: ArtifactAccess::Denied(&pins.artifact),
                ..CandidateEvidence::default()
            },
            Incompatibility::ArtifactAccess,
        ),
    ] {
        assert_eq!(
            assess(pins.retained(), candidate),
            Compatibility::Incompatible(mismatch)
        );
    }
}

#[test]
fn retained_pins_cannot_be_replaced_by_candidate_facts() {
    let pins = Pins::new(CodecId::Json, local());
    let mut changed = pins.objects.clone();
    changed.outputs.get_mut("producer").unwrap().max_bytes *= 2;
    let wrong_outcome = blob_digest(b"other canonical outcome");
    for (retained, mismatch) in [
        (
            RetainedObject {
                objects: Some(&changed),
                ..pins.retained()
            },
            Incompatibility::RetainedContract,
        ),
        (
            RetainedObject {
                producer: "unmanaged",
                ..pins.retained()
            },
            Incompatibility::RetainedContract,
        ),
        (
            RetainedObject {
                outcome: &wrong_outcome,
                ..pins.retained()
            },
            Incompatibility::ArtifactNotInOutcome,
        ),
        (
            RetainedObject {
                source_revision: "/same/host/path",
                ..pins.retained()
            },
            Incompatibility::RetainedIdentity,
        ),
    ] {
        assert_eq!(
            assess(retained, pins.candidate()),
            Compatibility::Incompatible(mismatch)
        );
    }
    let too_large = ArtifactRef::local(WORKSPACE, &blob_digest(b"large"), 129).unwrap();
    let pins = Pins::new(CodecId::Json, too_large);
    assert_eq!(
        assess(pins.retained(), pins.candidate()),
        Compatibility::Incompatible(Incompatibility::ArtifactTooLarge)
    );
}

#[test]
fn exact_access_requires_the_retained_version_not_just_identical_bytes() {
    let version = |id| ArtifactRef::s3(WORKSPACE, local().blob_digest(), 2, "objects", id).unwrap();
    let pins = Pins::new(CodecId::Json, version("one"));
    let other = version("two");
    assert!(matches!(
        assess(pins.retained(), pins.candidate()),
        Compatibility::VerifiedExact(_)
    ));
    for access in [
        ArtifactAccess::Verified(&other),
        ArtifactAccess::Denied(&other),
    ] {
        assert_eq!(
            assess(
                pins.retained(),
                CandidateEvidence {
                    access,
                    ..pins.candidate()
                }
            ),
            Compatibility::Unavailable(MissingEvidence::ArtifactAccess)
        );
    }
    assert_eq!(
        assess(
            RetainedObject {
                artifact: &other,
                ..pins.retained()
            },
            pins.candidate()
        ),
        Compatibility::Incompatible(Incompatibility::ArtifactNotInOutcome)
    );
}

#[test]
fn matching_executable_codec_descriptors_do_not_authenticate_python_code() {
    for id in [CodecId::Pickle, CodecId::Custom] {
        let pins = Pins::new(id, local());
        assert_eq!(
            assess(pins.retained(), pins.candidate()),
            Compatibility::Unavailable(MissingEvidence::ExecutableDecoderIdentity)
        );
    }
    let pins = Pins::new(CodecId::Custom, local());
    let mut other_module = pins.objects.outputs["producer"].clone();
    other_module.module = Some("other.codec".into());
    let mut other_version = pins.objects.outputs["producer"].clone();
    other_version.version += 1;
    for codec in [&other_module, &other_version] {
        assert_eq!(
            assess(
                pins.retained(),
                CandidateEvidence {
                    codec: Some(codec),
                    ..pins.candidate()
                }
            ),
            Compatibility::Incompatible(Incompatibility::DecoderContract)
        );
    }
}
