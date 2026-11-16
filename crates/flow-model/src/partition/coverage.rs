//! Exact immutable inputs to native accepted partition-coverage assessment.
use super::*;
use serde::Deserialize;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoverageRequest {
    pub expected_space_revision_id: String,
    pub asset_key_id: String,
    pub scope: asset::DeploymentScope,
    pub acceptance_event_id: String,
}
impl CoverageRequest {
    pub fn parse(input: &Value, limits: Limits) -> Result<Self, Error> {
        crate::identity::canonical(input, limits)?;
        crate::value::exact_fields(
            input.as_object().ok_or(Error("INVALID_COVERAGE_REQUEST"))?,
            &[
                "expected_space_revision_id",
                "asset_key_id",
                "scope",
                "acceptance_event_id",
            ],
        )?;
        let request = Self::deserialize(input).map_err(|_| Error("INVALID_COVERAGE_REQUEST"))?;
        asset::content_ref(&request.expected_space_revision_id, "partition_space")?;
        asset::content_ref(&request.asset_key_id, "asset_key")?;
        request.scope.validate(limits)?;
        if !crate::identity::is_event_id("acceptance", &request.acceptance_event_id) {
            return Err(Error("INVALID_PUBLICATION_EVENT"));
        }
        Ok(request)
    }
}
