//! Preconfigured transport coordinates, not access credentials or native effects.
use super::*;
use crate::artifact_ref::ArtifactRef;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedS3 {
    reference: ArtifactRef,
    frames: u64,
}

impl SealedS3 {
    pub fn new(reference: ArtifactRef, frames: u64) -> Result<Self, Error> {
        if reference.s3_object().is_none() || reference.byte_count() == 0 || frames == 0 {
            return Err(Error("INVALID_OBSERVATION"));
        }
        Ok(Self { reference, frames })
    }

    pub fn parse(value: &Value) -> Result<Self, Error> {
        fields(value, &["kind", "artifact", "frame_count"])?;
        if value["kind"] != SEALED_S3 {
            return Err(Error("INVALID_OBSERVATION"));
        }
        Self::new(
            ArtifactRef::parse_value(&value["artifact"])?,
            count(&value["frame_count"])?,
        )
    }

    pub fn matches_wire(value: &Value) -> bool {
        value["kind"] == SEALED_S3
    }

    pub fn witness(&self) -> Value {
        object!({"kind":SEALED_S3,"artifact":self.reference.to_value(),"frame_count":self.frames.to_string()})
    }

    pub fn reference(&self) -> &ArtifactRef {
        &self.reference
    }

    // The registration is the seal. These are deterministic journal inputs,
    // not a fetched head, remote listing, or claim of object-service provenance.
    pub fn publication(
        &self,
        r: &Registration,
        limits: Limits,
        maximum: usize,
    ) -> Result<(Value, Value), Error> {
        if !r.is_sealed_s3() {
            return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
        }
        let object = self
            .reference
            .s3_object()
            .ok_or(Error("INVALID_OBSERVATION"))?;
        let coordinates = object!([
            SEALED_S3,
            self.reference.workspace_id(),
            object.bucket,
            object.key,
            object.version_id
        ]);
        let segment = object!({"locator":"sealed-object","immutable_version":identity::blob_digest(&identity::canonical(&coordinates, limits)?),
            "byte_count":self.reference.byte_count().to_string(),"frame_count":self.frames.to_string(),"source_digest":self.reference.blob_digest()});
        let v = r.value();
        let sealed = object!({"profile":"SEALED_ATTEMPT/1","source_id":v["source"]["source_id"],"producer_id":v["producer_id"],
            "generation_id":v["generation_id"],"publication_sequence":"0","previous_manifest_digest":null,"segments":[segment],"seal":true});
        manifest(&sealed, r, limits, maximum)?;
        let head = object!({"registration_id":r.id(limits)?,"producer_id":v["producer_id"],"generation_id":v["generation_id"],
            "publication_sequence":"0","manifest_digest":identity::blob_digest(&identity::canonical(&sealed, limits)?)});
        Ok((head, sealed))
    }
}
