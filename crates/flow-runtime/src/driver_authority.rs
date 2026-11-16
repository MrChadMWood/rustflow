//! Native-approved catalogue and operator resources. Metadata review is not
//! execution permission; resolution still requires the process-bound dispatcher.
use crate::secrets::EnvironmentGrants;
use flow_model::{
    Error, Limits, credential_driver,
    credential_use::{CredentialUseContract, DriverInvocation},
};
use serde_json::Value;
pub struct DriverResourceGrants {
    entries: Vec<Value>,
}
#[derive(Debug)]
pub struct AuthorizedDriverUse {
    authority: Value,
}
impl DriverResourceGrants {
    pub fn new(metadata: &Value, limits: Limits) -> Result<Self, Error> {
        crate::provider_registry::validate_resources(metadata, limits)?;
        Ok(Self {
            entries: metadata
                .as_array()
                .ok_or(Error("INVALID_DRIVER_GRANT"))?
                .clone(),
        })
    }
    fn select(&self, request: &Value) -> Result<&Value, Error> {
        self.entries
            .iter()
            .find(|entry| {
                credential_driver::resource_request(entry).is_ok_and(|value| value == *request)
            })
            .ok_or(Error("DRIVER_RESOURCE_NOT_AUTHORIZED"))
    }
}
impl EnvironmentGrants {
    pub fn authorize_driver(
        &self,
        request: &Value,
        resources: &DriverResourceGrants,
        limits: Limits,
    ) -> Result<AuthorizedDriverUse, Error> {
        let grant = resources.select(request)?;
        credential_driver::validate_request(request, &grant["descriptor"], limits)?;
        crate::provider_registry::validate_configuration(request)?;
        let contract = credential_driver::contract(
            request,
            &grant["descriptor"],
            grant["reference_id"].as_str(),
            grant["capability_scope"].as_str(),
        )?;
        self.check(&contract["credential_bindings"])?;
        let authority = credential_driver::select_authorization(
            request,
            &contract["credential_bindings"],
            &Value::Array(resources.entries.clone()),
            limits,
        )?;
        Ok(AuthorizedDriverUse { authority })
    }
}
impl AuthorizedDriverUse {
    pub fn metadata(&self) -> Value {
        self.authority.clone()
    }
    pub fn validate_report(&self, report: &Value, limits: Limits) -> Result<(), Error> {
        let contract = &self.authority["credential_use"];
        let descriptor = &self.authority["descriptor"];
        let selected = DriverInvocation {
            driver_id: descriptor["contract"]["provider_id"]
                .as_str()
                .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,
            driver_build_digest: credential_driver::build_digest(descriptor)?,
            operation: descriptor["contract"]["operation"]
                .as_str()
                .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,
            account_scope: contract["account_scope"]
                .as_str()
                .ok_or(Error("INVALID_DRIVER_GRANT"))?,
            resource_scope: contract["resource_scope"]
                .as_str()
                .ok_or(Error("INVALID_DRIVER_GRANT"))?,
            delivery: "SUPERVISED_PRIVATE_FRAME_V1",
            credential_bindings: &contract["credential_bindings"],
            reporting: &contract["reporting"],
        };
        CredentialUseContract::parse(contract, limits)?
            .authorize(&selected)?
            .validate_report(report, limits)
    }
}
